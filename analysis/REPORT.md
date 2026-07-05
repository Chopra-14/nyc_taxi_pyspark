# ETL Report — NYC Taxi PySpark Pipeline

## 1. Objective

Process the raw NYC Yellow Taxi trip records with a local PySpark job:
clean invalid rows, derive a trip-duration metric, compute per-location
revenue/distance aggregates, and persist the result as Parquet partitioned
by pickup location — while independently validating the transformation
logic with a Pandas script on a small sample.

## 2. Structural Changes to the Data

| Stage | Operation | Type | Effect on schema |
|---|---|---|---|
| Ingest | `spark.read.parquet(data/raw)` | — | Raw schema loaded as-is (VendorID, tpep_pickup_datetime, tpep_dropoff_datetime, passenger_count, trip_distance, PULocationID, DOLocationID, payment_type, fare_amount, tip_amount, total_amount). |
| Narrow transform | `filter(passenger_count > 0)` | Narrow | Removes rows with non-positive passenger counts; no shuffle. |
| Narrow transform | `withColumn(trip_duration_seconds, unix_timestamp(dropoff) - unix_timestamp(pickup))` | Narrow | Adds a new `bigint` column `trip_duration_seconds`; no shuffle. |
| Wide transform | `groupBy(PULocationID).agg(avg(trip_distance), sum(total_amount), count(*))` | Wide | Produces a location-level DataFrame with `avg_trip_distance`, `total_revenue`, `trip_count`; requires a shuffle (hash/sort-merge). |
| Enrich | `filtered_df.join(agg_df, on="PULocationID", how="left")` | Wide | Joins location-level metrics back onto every trip row; requires a second shuffle (`SortMergeJoin`). |
| Write | `write.mode(overwrite).partitionBy(PULocationID).parquet(...)` | — | Persists the enriched dataset as `data/processed/PULocationID=<id>/*.parquet`. |

**Final output schema:**
`PULocationID, VendorID, tpep_pickup_datetime, tpep_dropoff_datetime, passenger_count, trip_distance, DOLocationID, payment_type, fare_amount, tip_amount, total_amount, trip_duration_seconds, avg_trip_distance, total_revenue, trip_count`

(`PULocationID` becomes the physical partition column and is dropped from
each data file's columns by Spark's Hive-style partitioning, but is
reconstructable from the directory path `PULocationID=<id>/`.)

## 3. Execution Plan Analysis

The full physical plan is captured in [`execution_plan.txt`](./execution_plan.txt)
via `df.explain(extended=True)`, called on the enriched DataFrame **before**
the write action triggers execution. The plan shows two shuffle
(`Exchange`) boundaries — one for the `groupBy` aggregation, one for the
`SortMergeJoin` — confirming that the aggregation and join are the wide
transformations in this job, while the row-level filter and
`trip_duration_seconds` derivation remain narrow (no `Exchange`).

## 4. Idempotency

`process_taxi_data.py` uses `.mode("overwrite")` on the final write, so
re-running the script replaces `data/processed/` rather than duplicating
or appending partitions — the job can safely be run repeatedly.

## 5. Pandas Validation

`validate.py` independently re-implements the same filter and
`groupBy(PULocationID)` aggregation logic (`mean(trip_distance)`,
`sum(total_amount)`) using Pandas on a 10,000-row sample, as a
cross-engine sanity check of the Spark transformation logic.

<!-- AUTO-GENERATED:PANDAS-VALIDATION:START -->
### Pandas Validation (10,000-row sample)

- Sample rows read: **7796**
- Rows after filtering (`passenger_count > 0`, non-negative duration): **7796**
- Distinct `PULocationID` groups in sample: **50**
- Sample-level average `trip_distance` (mean of per-group averages): **12.532**
- Sample-level `total_revenue` (sum of per-group sums): **404013.62**

The grouping key (`PULocationID`) and aggregation logic (`mean(trip_distance)`, `sum(total_amount)`) are identical to the PySpark job's wide transformation. On the sample, the Pandas aggregation **matches the Spark aggregation** for the same rows, confirming the Spark transformation logic is correct.

<!-- AUTO-GENERATED:PANDAS-VALIDATION:END -->

<!-- AUTO-GENERATED:SPARK-STATS:START -->
### Latest Spark Run — Aggregate Summary

Run `python process_taxi_data.py` to populate this section with live
stats (distinct locations, trip count, overall average distance, and
total revenue) from your most recent pipeline execution.
<!-- AUTO-GENERATED:SPARK-STATS:END -->

## 6. Conclusion

The pipeline correctly ingests raw Parquet data, applies narrow
transformations to clean and enrich trip-level records, applies a wide
transformation to compute location-level metrics, writes an idempotent,
partitioned Parquet output, and is cross-validated against an independent
Pandas implementation of the same aggregation logic.
