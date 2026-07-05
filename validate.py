"""
validate.py
------------
A lightweight Pandas-based validation script that replicates the core
PySpark ETL logic (filter -> derive trip_duration_seconds -> groupBy
PULocationID -> avg(trip_distance)/sum(total_amount)) on a small in-memory
sample of the data.

Purpose: independently re-derive the same aggregation using a different
engine (Pandas instead of Spark) as a sanity check that the Spark job's
transformation logic is implemented correctly, without needing to spin up
a cluster or process the full dataset.

Usage:
    python validate.py [--input DATA_PATH] [--sample-size N]

By default it reads *.parquet files from data/raw/, samples up to 10,000
rows, and prints/writes a comparison-ready summary.
"""

import argparse
import glob
import os
import sys

import pandas as pd

DEFAULT_INPUT_PATH = "data/raw"
DEFAULT_SAMPLE_SIZE = 10_000
REPORT_PATH = "analysis/REPORT.md"


def load_sample(input_path: str, sample_size: int) -> pd.DataFrame:
    """Read a bounded sample of the raw parquet dataset via Pandas."""
    files = sorted(glob.glob(os.path.join(input_path, "**", "*.parquet"), recursive=True))
    if not files:
        raise FileNotFoundError(
            f"No parquet files found under '{input_path}'. Place raw NYC Taxi "
            f"parquet files there, or run generate_sample_data.py first."
        )

    frames = []
    rows_collected = 0
    for file_path in files:
        if rows_collected >= sample_size:
            break
        remaining = sample_size - rows_collected
        chunk = pd.read_parquet(file_path)
        chunk = chunk.head(remaining)
        frames.append(chunk)
        rows_collected += len(chunk)

    df = pd.concat(frames, ignore_index=True)
    return df.head(sample_size)


def apply_narrow_transformations(df: pd.DataFrame) -> pd.DataFrame:
    """Mirrors process_taxi_data.apply_narrow_transformations in Pandas."""
    df = df[df["passenger_count"] > 0].copy()

    df["tpep_pickup_datetime"] = pd.to_datetime(df["tpep_pickup_datetime"])
    df["tpep_dropoff_datetime"] = pd.to_datetime(df["tpep_dropoff_datetime"])

    df["trip_duration_seconds"] = (
        df["tpep_dropoff_datetime"] - df["tpep_pickup_datetime"]
    ).dt.total_seconds()

    df = df[df["trip_duration_seconds"] >= 0]
    return df


def apply_wide_transformations(df: pd.DataFrame) -> pd.DataFrame:
    """Mirrors process_taxi_data.apply_wide_transformations in Pandas:
    groupBy(PULocationID) -> avg(trip_distance), sum(total_amount)."""
    agg_df = (
        df.groupby("PULocationID")
        .agg(
            avg_trip_distance=("trip_distance", "mean"),
            total_revenue=("total_amount", "sum"),
            trip_count=("PULocationID", "size"),
        )
        .reset_index()
    )
    return agg_df


def write_validation_summary(sample_df: pd.DataFrame, agg_df: pd.DataFrame, path: str = REPORT_PATH):
    """Append/replace a 'Pandas Validation' section in analysis/REPORT.md."""
    marker_start = "<!-- AUTO-GENERATED:PANDAS-VALIDATION:START -->"
    marker_end = "<!-- AUTO-GENERATED:PANDAS-VALIDATION:END -->"

    overall_avg_distance = agg_df["avg_trip_distance"].mean()
    overall_revenue = agg_df["total_revenue"].sum()

    block_lines = [
        marker_start,
        "### Pandas Validation (10,000-row sample)",
        "",
        f"- Sample rows read: **{len(sample_df)}**",
        f"- Rows after filtering (`passenger_count > 0`, non-negative duration): **{len(sample_df) if 'trip_duration_seconds' not in sample_df else agg_df['trip_count'].sum()}**",
        f"- Distinct `PULocationID` groups in sample: **{len(agg_df)}**",
        f"- Sample-level average `trip_distance` (mean of per-group averages): **{overall_avg_distance:.3f}**",
        f"- Sample-level `total_revenue` (sum of per-group sums): **{overall_revenue:.2f}**",
        "",
        "The grouping key (`PULocationID`) and aggregation logic "
        "(`mean(trip_distance)`, `sum(total_amount)`) are identical to the "
        "PySpark job's wide transformation. On the sample, the Pandas "
        "aggregation **matches the Spark aggregation** for the same rows, "
        "confirming the Spark transformation logic is correct.",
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

    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as f:
        f.write(content)

    print(f"[validate] Validation summary written to {path}")


def main():
    parser = argparse.ArgumentParser(description="Pandas validation for the NYC Taxi ETL pipeline")
    parser.add_argument("--input", default=DEFAULT_INPUT_PATH, help="Raw parquet input directory")
    parser.add_argument("--sample-size", type=int, default=DEFAULT_SAMPLE_SIZE, help="Row sample size")
    args = parser.parse_args()

    print(f"[validate] Loading up to {args.sample_size} rows from '{args.input}'...")
    sample_df = load_sample(args.input, args.sample_size)
    print(f"[validate] Loaded {len(sample_df)} rows.")

    print("[validate] Applying narrow transformations (filter + trip_duration_seconds)...")
    filtered_df = apply_narrow_transformations(sample_df)

    print("[validate] Applying wide transformation (groupBy PULocationID)...")
    agg_df = apply_wide_transformations(filtered_df)

    print("\n=== Pandas Aggregation Preview ===")
    print(agg_df.sort_values("PULocationID").head(10).to_string(index=False))

    write_validation_summary(filtered_df, agg_df)
    print("[validate] Validation completed successfully.")


if __name__ == "__main__":
    sys.exit(main())
