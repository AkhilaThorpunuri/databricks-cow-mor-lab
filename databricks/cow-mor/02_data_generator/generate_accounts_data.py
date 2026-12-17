"""Incremental data generator for Databricks Unity Catalog Volumes.

Each time you run this script in Databricks Serverless:
1. It checks existing Insert Parquets (if any) to pick the next account_id sequence.
2. It appends a new batch of Insert Parquet files into:
       /Volumes/workspace/tinitiate_sales_deltalake/base/parquets_demo/inserts/
3. It writes matching Update and Delete Parquet files into:
       /Volumes/workspace/tinitiate_sales_deltalake/base/parquets_demo/updates_deletes/updates/
       /Volumes/workspace/tinitiate_sales_deltalake/base/parquets_demo/updates_deletes/deletes/
"""

from __future__ import annotations

from datetime import date, timedelta
import random

from pyspark.sql import SparkSession  # type: ignore
from pyspark.sql.types import DateType, StringType, StructField, StructType  # type: ignore

VOLUME_BASE_PATH = "/Volumes/workspace/tinitiate_sales_deltalake/base/parquets_demo"
INSERTS_PATH = f"{VOLUME_BASE_PATH}/inserts"
UPDATES_PATH = f"{VOLUME_BASE_PATH}/updates_deletes/updates"
DELETES_PATH = f"{VOLUME_BASE_PATH}/updates_deletes/deletes"

ACCOUNT_TYPES = ["CHECKING", "SAVINGS", "ISA"]
SORT_CODES = ["10-20-30", "20-00-00", "40-47-84", "60-16-13"]

ACCOUNTS_SCHEMA = StructType([
    StructField("account_id", StringType(), False),
    StructField("customer_id", StringType(), False),
    StructField("employer_id", StringType(), False),
    StructField("account_type", StringType(), False),
    StructField("sort_code", StringType(), False),
    StructField("open_date", DateType(), False),
])

CDC_SCHEMA = StructType(
    ACCOUNTS_SCHEMA.fields + [StructField("op_type", StringType(), False)]
)


def _get_next_start_index(spark: SparkSession) -> int:
    """Return the next account_id integer suffix based on existing Insert Parquets."""
    try:
        existing_df = spark.read.parquet(INSERTS_PATH)
        count = existing_df.count()
        return count + 1
    except Exception:  # noqa: BLE001 - folder does not exist yet on first run
        return 1


def generate_batch_to_volume(
    spark: SparkSession,
    num_rows: int = 20,
    num_updates: int = 4,
    num_deletes: int = 3,
    seed: int | None = None,
) -> dict[str, str]:
    """Append new Insert Parquets and write matching Update/Delete Parquets to the Volume."""
    start_index = _get_next_start_index(spark)
    rng = random.Random(seed if seed is not None else 42 + start_index)
    base_date = date(2025, 1, 1)

    insert_rows = [
        (
            f"ACC_{i:04d}",
            f"CUST_{100 + i}",
            f"EMP_{200 + (i % 25)}",
            rng.choice(ACCOUNT_TYPES),
            rng.choice(SORT_CODES),
            base_date + timedelta(days=rng.randint(0, 365)),
        )
        for i in range(start_index, start_index + num_rows)
    ]

    update_rows = [
        (
            row[0],
            row[1],
            row[2],
            rng.choice([t for t in ACCOUNT_TYPES if t != row[3]]),
            rng.choice(SORT_CODES),
            row[5],
            "UPDATE",
        )
        for row in insert_rows[:num_updates]
    ]
    delete_rows = [
        (*row, "DELETE")
        for row in insert_rows[num_updates : num_updates + num_deletes]
    ]

    # Append new Insert Parquets so each run adds more data to /inserts
    spark.createDataFrame(insert_rows, schema=ACCOUNTS_SCHEMA).write.mode("append").parquet(INSERTS_PATH)

    # Write Update and Delete Parquets for this batch under /updates_deletes
    spark.createDataFrame(update_rows, schema=CDC_SCHEMA).write.mode("overwrite").parquet(UPDATES_PATH)
    spark.createDataFrame(delete_rows, schema=CDC_SCHEMA).write.mode("overwrite").parquet(DELETES_PATH)

    print(f"Added {num_rows} insert rows (ACC_{start_index:04d}..ACC_{start_index + num_rows - 1:04d}) -> {INSERTS_PATH}")
    print(f"Wrote {num_updates} update rows -> {UPDATES_PATH}")
    print(f"Wrote {num_deletes} delete rows -> {DELETES_PATH}")

    return {
        "inserts": INSERTS_PATH,
        "updates": UPDATES_PATH,
        "deletes": DELETES_PATH,
    }


if __name__ == "__main__":
    spark_session = SparkSession.builder.getOrCreate()
    generate_batch_to_volume(spark_session)
