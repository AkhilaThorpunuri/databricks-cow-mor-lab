"""Apache Iceberg CoW vs MoR Insert, Update, and Delete driven by the exact same
Unity Catalog Volume Parquets used for Delta Lake.

Reads from:
  - /Volumes/workspace/tinitiate_sales_deltalake/base/parquets_demo/inserts/
  - /Volumes/workspace/tinitiate_sales_deltalake/base/parquets_demo/updates_deletes/updates/
  - /Volumes/workspace/tinitiate_sales_deltalake/base/parquets_demo/updates_deletes/deletes/

Applies each operation to both:
  - workspace.tinitiate_sales_iceberg.accounts_cow_lab (copy-on-write)
  - workspace.tinitiate_sales_iceberg.accounts_mor_lab (merge-on-read)
"""

from __future__ import annotations

from pyspark.sql import SparkSession  # type: ignore

CATALOG_SCHEMA = "workspace.tinitiate_sales_iceberg"
COW_TABLE = f"{CATALOG_SCHEMA}.accounts_cow_lab"
MOR_TABLE = f"{CATALOG_SCHEMA}.accounts_mor_lab"

VOLUME_BASE_PATH = "/Volumes/workspace/tinitiate_sales_deltalake/base/parquets_demo"
INSERTS_PATH = f"{VOLUME_BASE_PATH}/inserts"
UPDATES_PATH = f"{VOLUME_BASE_PATH}/updates_deletes/updates"
DELETES_PATH = f"{VOLUME_BASE_PATH}/updates_deletes/deletes"


def _show_history_and_select_plan(spark: SparkSession, stage: str) -> None:
    """Display latest history/snapshots and SELECT execution plan for Iceberg CoW vs MoR."""
    for label, tbl in [("Iceberg CoW", COW_TABLE), ("Iceberg MoR", MOR_TABLE)]:
        print(f"\n=== [{stage}] {label} History: {tbl} ===")
        spark.sql(f"DESCRIBE HISTORY {tbl}").show(5, truncate=False)

        print(f"=== [{stage}] {label} SELECT Execution Plan: {tbl} ===")
        spark.sql(f"SELECT * FROM {tbl} WHERE account_type = 'SAVINGS'").explain(mode="formatted")


def run_iceberg_cow_mor_from_parquets(spark: SparkSession) -> None:
    """Run INSERT, UPDATE, and DELETE from the same Volume Parquets on Iceberg CoW and MoR tables."""
    # Register temp views from the same Volume Parquets used by Delta Lake
    spark.read.parquet(INSERTS_PATH).createOrReplaceTempView("_tmp_accounts_inserts")
    spark.read.parquet(UPDATES_PATH).createOrReplaceTempView("_tmp_accounts_updates")
    spark.read.parquet(DELETES_PATH).createOrReplaceTempView("_tmp_accounts_deletes")

    # 1. INSERT from /inserts Parquet files
    for tbl in (COW_TABLE, MOR_TABLE):
        spark.sql(f"""
            MERGE INTO {tbl} AS t
            USING _tmp_accounts_inserts AS s
            ON t.account_id = s.account_id
            WHEN NOT MATCHED THEN INSERT *
        """)
    _show_history_and_select_plan(spark, "AFTER INSERT")

    # 2. UPDATE from /updates_deletes/updates Parquet files
    for tbl in (COW_TABLE, MOR_TABLE):
        spark.sql(f"""
            MERGE INTO {tbl} AS t
            USING _tmp_accounts_updates AS s
            ON t.account_id = s.account_id
            WHEN MATCHED THEN UPDATE SET
                t.account_type = s.account_type,
                t.sort_code = s.sort_code
        """)
    _show_history_and_select_plan(spark, "AFTER UPDATE")

    # 3. DELETE from /updates_deletes/deletes Parquet files
    for tbl in (COW_TABLE, MOR_TABLE):
        spark.sql(f"""
            MERGE INTO {tbl} AS t
            USING _tmp_accounts_deletes AS s
            ON t.account_id = s.account_id
            WHEN MATCHED THEN DELETE
        """)
    _show_history_and_select_plan(spark, "AFTER DELETE")

    # 4. OPTIMIZE both Iceberg tables to compact files & materialize v3 deletion vectors
    for tbl in (COW_TABLE, MOR_TABLE):
        spark.sql(f"OPTIMIZE {tbl}")
    _show_history_and_select_plan(spark, "AFTER OPTIMIZE")


if __name__ == "__main__":
    spark_session = SparkSession.builder.getOrCreate()
    run_iceberg_cow_mor_from_parquets(spark_session)
