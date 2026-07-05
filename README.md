# NYC Taxi PySpark ETL Pipeline

A local PySpark ETL pipeline that ingests raw NYC Yellow Taxi trip records
(Parquet), cleans and enriches them, computes per-location aggregate
metrics, and writes a partitioned, idempotent Parquet output — with an
independent Pandas-based validation of the aggregation logic and a
captured Spark execution plan for performance analysis.

## What it does

1. **Ingest** — reads raw Parquet trip data with a local `SparkSession`.
2. **Narrow transformations** (no shuffle):
   - filters out rows where `passenger_count <= 0`
   - derives `trip_duration_seconds` from `tpep_dropoff_datetime - tpep_pickup_datetime`
3. **Wide transformation** (shuffle): `groupBy(PULocationID)` →
   `avg(trip_distance)` as `avg_trip_distance`, `sum(total_amount)` as
   `total_revenue`.
4. **Enrich** — joins the location-level aggregates back onto the
   trip-level rows.
5. **Explain** — captures `df.explain(extended=True)` to
   `analysis/execution_plan.txt` *before* the write executes.
6. **Write** — persists the result to `data/processed/`, partitioned by
   `PULocationID`, using `.mode("overwrite")` for idempotent re-runs.
7. **Validate** — `validate.py` independently re-implements the same
   filter + groupBy/aggregate logic in Pandas on a 10,000-row sample and
   updates `analysis/REPORT.md` with the comparison.

## Project structure

```
.
├── process_taxi_data.py       # Main PySpark ETL job
├── validate.py                 # Pandas validation script (10k-row sample)
├── generate_sample_data.py     # Optional: synthetic data generator for local testing
├── requirements.txt
├── README.md
├── .gitignore
├── analysis/
│   ├── execution_plan.txt      # Captured df.explain(extended=True) output
│   └── REPORT.md               # Schema changes + validation results
└── data/                       # Not committed — see "Getting the data" below
    ├── raw/                    # Place raw *.parquet NYC Taxi files here
    └── processed/              # Pipeline output (PULocationID=<id>/*.parquet)
```

## Getting the data

Download one or more months of NYC Yellow Taxi trip records (Parquet
format) from the official TLC site and place the file(s) under `data/raw/`:

> https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page

Example:

```bash
mkdir -p data/raw
curl -o data/raw/yellow_tripdata_2024-01.parquet \
  https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet
```

**No internet access / just want to smoke-test the pipeline?** Generate a
synthetic sample dataset with the same schema instead:

```bash
python generate_sample_data.py --rows 200000 --output data/raw
```

## Setup & run (single command)

```bash
pip install -r requirements.txt && python process_taxi_data.py
```

Then run the independent Pandas validation:

```bash
python validate.py
```

### Step by step

```bash
# 1. Create and activate a virtual environment (recommended)
python3 -m venv .venv
source .venv/bin/activate        # Windows: .venv\Scripts\activate

# 2. Install dependencies
pip install -r requirements.txt

# 3. (Optional) generate a synthetic sample if you don't have real data yet
python generate_sample_data.py --rows 200000 --output data/raw

# 4. Run the PySpark ETL pipeline
python process_taxi_data.py

# 5. Run the Pandas validation on a sample
python validate.py

# 6. Inspect results
cat analysis/execution_plan.txt
cat analysis/REPORT.md
ls data/processed/            # PULocationID=1/, PULocationID=2/, ...
```

## Verifying the output

```bash
# Confirm Hive-style partitioning by pickup location
ls data/processed/ | head

# Inspect the schema and a few rows of one partition with Pandas
python -c "import pandas as pd; print(pd.read_parquet('data/processed').head())"
```

## Design notes

- **Narrow vs. wide transformations**: the filter and `withColumn` for
  `trip_duration_seconds` operate row-by-row and require no data movement
  across partitions (narrow). The `groupBy(PULocationID)` aggregation and
  the subsequent join of aggregates back onto trip-level rows both require
  a shuffle (wide) — visible in `analysis/execution_plan.txt` as
  `Exchange hashpartitioning(...)` / `SortMergeJoin` stages.
- **Idempotency**: `.mode("overwrite")` on the final write means the job
  can be re-run any number of times without failing or duplicating data.
- **Partitioning**: writing with `.partitionBy("PULocationID")` produces
  Hive-style subdirectories (`PULocationID=<id>/`), which both speeds up
  downstream queries that filter on pickup location and satisfies the
  task's partitioning requirement.
- **Execution plan capture**: `explain(extended=True)` is called on the
  DataFrame *before* the write action, so the captured plan reflects the
  full lineage (scan → filter → project → aggregate → join) rather than
  just the write step.

## Requirements

- Python 3.9+
- PySpark 3.5+ (bundles its own Java-based execution engine; requires a
  JDK 8/11/17 on `PATH`)
- Pandas, PyArrow (or fastparquet) for the validation script
