"""Compare SELECT execution plans and row counts across Delta Lake and Iceberg CoW/MoR tables
loaded from the exact same Unity Catalog Volume Parquets.
"""

from __future__ import annotations

from pyspark.sql import SparkSession  # type: ignore

TABLES = [
    ("Delta Lake CoW", "workspace.tinitiate_sales_deltalake.accounts_cow_lab"),
    ("Delta Lake MoR", "workspace.tinitiate_sales_deltalake.accounts_mor_lab"),
    ("Iceberg CoW",    "workspace.tinitiate_sales_iceberg.accounts_cow_lab"),
    ("Iceberg MoR",    "workspace.tinitiate_sales_iceberg.accounts_mor_lab"),
]


def compare_select_execution_plans(spark: SparkSession, account_type: str = "SAVINGS") -> None:
    """Print row counts and formatted SELECT execution plans for all four CoW/MoR tables."""
    for label, table in TABLES:
        print(f"\n==================== {label}: {table} ====================")
        try:
            count = spark.table(table).count()
            print(f"Total rows: {count}")
            df = spark.sql(f"""
                SELECT account_id, customer_id, account_type, sort_code, open_date
                FROM {table}
                WHERE account_type = '{account_type}'
            """)
            df.explain(mode="formatted")
        except Exception as exc:  # noqa: BLE001
            print(f"Skipping {table}: {exc}")


if __name__ == "__main__":
    spark_session = SparkSession.builder.getOrCreate()
    compare_select_execution_plans(spark_session)
