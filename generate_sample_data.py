"""
generate_sample_data.py
-------------------------
Optional helper script. The real NYC TLC Yellow Taxi Trip Records are
downloaded from:
    https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page

If you don't want to download a multi-hundred-MB file just to smoke-test
the pipeline, this script generates a synthetic Parquet dataset with the
same schema/column names used by process_taxi_data.py and validate.py, so
you can run the full pipeline end-to-end locally in seconds.

Usage:
    python generate_sample_data.py --rows 200000 --output data/raw

For grading / real evaluation, replace data/raw with an actual NYC TLC
Yellow Taxi parquet file (e.g. yellow_tripdata_2024-01.parquet).
"""

import argparse
import os
import random
from datetime import datetime, timedelta

import pandas as pd


def generate_dataframe(n_rows: int, n_locations: int = 50, seed: int = 42) -> pd.DataFrame:
    random.seed(seed)
    base_time = datetime(2024, 1, 1)

    pickup_times = []
    dropoff_times = []
    for _ in range(n_rows):
        pickup_offset = random.randint(0, 30 * 24 * 3600)
        duration = random.randint(0, 3600 * 2)  # up to 2 hours
        pickup = base_time + timedelta(seconds=pickup_offset)
        dropoff = pickup + timedelta(seconds=duration)
        pickup_times.append(pickup)
        dropoff_times.append(dropoff)

    df = pd.DataFrame(
        {
            "VendorID": [random.choice([1, 2]) for _ in range(n_rows)],
            "tpep_pickup_datetime": pickup_times,
            "tpep_dropoff_datetime": dropoff_times,
            # A slice of rows intentionally has passenger_count <= 0 to
            # exercise the filtering logic.
            "passenger_count": [
                random.choice([0, 1, 1, 1, 2, 2, 3, 4, -1]) for _ in range(n_rows)
            ],
            "trip_distance": [round(random.uniform(0.1, 25.0), 2) for _ in range(n_rows)],
            "PULocationID": [random.randint(1, n_locations) for _ in range(n_rows)],
            "DOLocationID": [random.randint(1, n_locations) for _ in range(n_rows)],
            "payment_type": [random.randint(1, 4) for _ in range(n_rows)],
            "fare_amount": [round(random.uniform(2.5, 80.0), 2) for _ in range(n_rows)],
            "tip_amount": [round(random.uniform(0.0, 15.0), 2) for _ in range(n_rows)],
            "total_amount": [round(random.uniform(3.0, 100.0), 2) for _ in range(n_rows)],
        }
    )
    return df


def main():
    parser = argparse.ArgumentParser(description="Generate a synthetic NYC-Taxi-shaped sample dataset")
    parser.add_argument("--rows", type=int, default=200_000, help="Number of synthetic rows to generate")
    parser.add_argument("--output", default="data/raw", help="Output directory for the parquet file")
    args = parser.parse_args()

    os.makedirs(args.output, exist_ok=True)
    df = generate_dataframe(args.rows)
    out_file = os.path.join(args.output, "sample_taxi_data.parquet")
    df.to_parquet(out_file, engine="pyarrow", index=False)
    print(f"Generated {len(df)} synthetic rows -> {out_file}")


if __name__ == "__main__":
    main()
