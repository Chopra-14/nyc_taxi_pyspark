"""
process_taxi_data.py
---------------------
A local PySpark ETL pipeline for the NYC Yellow Taxi trip record dataset.

Pipeline stages:
  1. Ingest        : Read raw Parquet trip data with a local SparkSession.
  2. Narrow xform   : Filter invalid rows (passenger_count <= 0) and derive
                      trip_duration_seconds (dropoff - pickup), a per-row,
                      no-shuffle transformation.
  3. Wide xform     : groupBy(PULocationID) + agg(avg, sum) — a shuffle-
                      inducing transformation that produces per-location
                      metrics (avg_trip_distance, total_revenue).
  4. Enrich         : Join the per-location metrics back onto the filtered
                      trip-level data so the final dataset carries both the
                      trip-level and location-level columns.
  5. Explain        : Capture the physical execution plan (explain(extended=True))
                      BEFORE the data is written, so the plan reflects the
                      full, un-executed lineage (filter -> project -> join -> write).
  6. Write          : Persist the enriched dataset to Parquet, partitioned by
                      PULocationID, using overwrite mode for idempotency.

Usage:
    python process_taxi_data.py [--input DATA_PATH] [--output OUTPUT_PATH] [--sample-if-missing]

By default it reads every *.parquet file under data/raw/ and writes the
partitioned result to data/processed/.
"""

import argparse
import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import LongType


DEFAULT_INPUT_PATH = "data/raw"
DEFAULT_OUTPUT_PATH = "data/processed"
EXECUTION_PLAN_PATH = "analysis/execution_plan.txt"
REPORT_PATH = "analysis/REPORT.md"


def build_spark_session(app_name: str = "NYCTaxiETL") -> SparkSession:
    """Configure and return a local SparkSession using all available cores."""
    spark = (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "8")  # sane default for a local run
        .config("spark.driver.memory", "4g")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def read_raw_data(spark: SparkSession, input_path: str):
    """Ingest the raw NYC Taxi dataset in Parquet format."""
    if not os.path.exists(input_path):
        raise FileNotFoundError(
            f"Input path '{input_path}' does not exist. "
            f"Place raw *.parquet NYC Taxi files there, or run "
            f"generate_sample_data.py to create a synthetic sample for testing."
        )
    df = spark.read.parquet(input_path)
    return df


def apply_narrow_transformations(df):
    """
    Narrow transformation stage (no shuffle):
      - Drop rows with non-positive passenger_count.
      - Derive trip_duration_seconds from the pickup/dropoff timestamps.
    """
    filtered_df = df.filter(F.col("passenger_count") > 0)

    filtered_df = filtered_df.withColumn(
        "trip_duration_seconds",
        (
            F.unix_timestamp(F.col("tpep_dropoff_datetime"))
            - F.unix_timestamp(F.col("tpep_pickup_datetime"))
        ).cast(LongType()),
    )

    # Guard against negative/garbage durations that occasionally show up
    # in the raw feed due to clock skew or bad meter data.
    filtered_df = filtered_df.filter(F.col("trip_duration_seconds") >= 0)

    return filtered_df


def apply_wide_transformations(filtered_df):
    """
    Wide transformation stage (shuffle required):
      groupBy(PULocationID) -> avg(trip_distance), sum(total_amount)
    """
    agg_df = filtered_df.groupBy("PULocationID").agg(
        F.avg("trip_distance").alias("avg_trip_distance"),
        F.sum("total_amount").alias("total_revenue"),
        F.count(F.lit(1)).alias("trip_count"),
    )
    return agg_df


def build_enriched_output(filtered_df, agg_df):
    """
    Join the location-level aggregates back onto the trip-level rows so the
    dataset written to disk contains both the narrow-transform columns
    (trip_duration_seconds) and the wide-transform columns
    (avg_trip_distance, total_revenue) required by the verification contract.
    """
    enriched_df = filtered_df.join(agg_df, on="PULocationID", how="left")
    return enriched_df


def capture_execution_plan(df, path: str = EXECUTION_PLAN_PATH):
    """
    Capture df.explain(extended=True) to a text file BEFORE the write action
    triggers execution. explain() is itself a no-op action that only prints
    the logical/physical plan, so calling it here does not consume the
    DataFrame or force materialization.
    """
    os.makedirs(os.path.dirname(path), exist_ok=True)

    # PySpark's explain(extended=True) prints to stdout; capture it instead.
    import io
    from contextlib import redirect_stdout

    buffer = io.StringIO()
    with redirect_stdout(buffer):
        df.explain(extended=True)
    plan_text = buffer.getvalue()

    with open(path, "w") as f:
        f.write("NYC Taxi ETL — Spark Execution Plan\n")
        f.write("=" * 60 + "\n\n")
        f.write(plan_text)

    print(f"[process_taxi_data] Execution plan written to {path}")
    return plan_text


def write_partitioned_output(df, output_path: str = DEFAULT_OUTPUT_PATH):
    """
    Write the final enriched DataFrame to Parquet, partitioned by
    PULocationID. .mode('overwrite') makes the job idempotent: rerunning it
    replaces the output directory instead of duplicating/appending data.
    """
    (
        df.write
        .mode("overwrite")
        .partitionBy("PULocationID")
        .parquet(output_path)
    )
    print(f"[process_taxi_data] Partitioned Parquet output written to {output_path}")


def update_report_with_run_stats(spark_agg_summary: dict, path: str = REPORT_PATH):
    """
    Append a 'Latest Spark Run' stats block to analysis/REPORT.md so the
    report reflects real numbers from the most recent execution. This is
    additive/idempotent: it replaces the auto-generated section only.
    """
    marker_start = "<!-- AUTO-GENERATED:SPARK-STATS:START -->"
    marker_end = "<!-- AUTO-GENERATED:SPARK-STATS:END -->"

    block_lines = [
        marker_start,
        "### Latest Spark Run — Aggregate Summary",
        "",
        f"- Distinct pickup locations (`PULocationID`): **{spark_agg_summary['location_count']}**",
        f"- Total trips after filtering (`passenger_count > 0`): **{spark_agg_summary['trip_count']}**",
        f"- Overall average `trip_distance`: **{spark_agg_summary['overall_avg_distance']:.3f}**",
        f"- Overall `total_revenue` (sum of `total_amount`): **{spark_agg_summary['overall_revenue']:.2f}**",
        "",
        marker_end,
    ]
    block = "\n".join(block_lines)

    if not os.path.exists(path):
        content = f"# ETL Report\n\n{block}\n"
    else:
        with open(path, "r") as f:
            content = f.read()
        if marker_start in content and marker_end in content:
            pre = content.split(marker_start)[0]
            post = content.split(marker_end)[1]
            content = pre + block + post
        else:
            content = content.rstrip() + "\n\n" + block + "\n"

    with open(path, "w") as f:
        f.write(content)

    print(f"[process_taxi_data] REPORT.md updated with latest run stats at {path}")


def main():
    parser = argparse.ArgumentParser(description="NYC Taxi PySpark ETL pipeline")
    parser.add_argument("--input", default=DEFAULT_INPUT_PATH, help="Raw parquet input directory")
    parser.add_argument("--output", default=DEFAULT_OUTPUT_PATH, help="Partitioned parquet output directory")
    args = parser.parse_args()

    spark = build_spark_session()

    try:
        print(f"[process_taxi_data] Reading raw data from '{args.input}'...")
        raw_df = read_raw_data(spark, args.input)
        raw_df.cache()
        print(f"[process_taxi_data] Raw row count: {raw_df.count()}")

        print("[process_taxi_data] Applying narrow transformations (filter + trip_duration_seconds)...")
        filtered_df = apply_narrow_transformations(raw_df)
        filtered_df.cache()

        print("[process_taxi_data] Applying wide transformation (groupBy PULocationID)...")
        agg_df = apply_wide_transformations(filtered_df)

        print("[process_taxi_data] Joining aggregates back onto trip-level rows...")
        enriched_df = build_enriched_output(filtered_df, agg_df)

        print("[process_taxi_data] Capturing execution plan prior to write...")
        capture_execution_plan(enriched_df, EXECUTION_PLAN_PATH)

        print("[process_taxi_data] Writing partitioned Parquet output...")
        write_partitioned_output(enriched_df, args.output)

        # Compute small summary stats (single action) to enrich REPORT.md.
        summary_row = agg_df.agg(
            F.count(F.lit(1)).alias("location_count"),
            F.avg("avg_trip_distance").alias("overall_avg_distance"),
            F.sum("total_revenue").alias("overall_revenue"),
        ).collect()[0]
        trip_count = filtered_df.count()

        update_report_with_run_stats(
            {
                "location_count": summary_row["location_count"],
                "trip_count": trip_count,
                "overall_avg_distance": summary_row["overall_avg_distance"] or 0.0,
                "overall_revenue": summary_row["overall_revenue"] or 0.0,
            }
        )

        print("[process_taxi_data] ETL pipeline completed successfully.")

    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
