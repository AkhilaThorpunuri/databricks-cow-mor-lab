"""Delta Lake CoW vs MoR Insert, Update, and Delete driven by Unity Catalog Volume Parquets.

Reads from:
  - /Volumes/workspace/tinitiate_sales_deltalake/base/parquets_demo/inserts/
  - /Volumes/workspace/tinitiate_sales_deltalake/base/parquets_demo/updates_deletes/updates/
  - /Volumes/workspace/tinitiate_sales_deltalake/base/parquets_demo/updates_deletes/deletes/

Applies each operation to both:
  - workspace.tinitiate_sales_deltalake.accounts_cow_lab (Copy-on-Write: Deletion Vectors OFF)
  - workspace.tinitiate_sales_deltalake.accounts_mor_lab (Merge-on-Read: Deletion Vectors ON)
"""

from __future__ import annotations

from delta.tables import DeltaTable  # type: ignore
from pyspark.sql import SparkSession  # type: ignore

CATALOG_SCHEMA = "workspace.tinitiate_sales_deltalake"
COW_TABLE = f"{CATALOG_SCHEMA}.accounts_cow_lab"
MOR_TABLE = f"{CATALOG_SCHEMA}.accounts_mor_lab"

VOLUME_BASE_PATH = "/Volumes/workspace/tinitiate_sales_deltalake/base/parquets_demo"
INSERTS_PATH = f"{VOLUME_BASE_PATH}/inserts"
UPDATES_PATH = f"{VOLUME_BASE_PATH}/updates_deletes/updates"
DELETES_PATH = f"{VOLUME_BASE_PATH}/updates_deletes/deletes"


def _show_history_and_select_plan(spark: SparkSession, stage: str) -> None:
    """Display latest commit operationMetrics and SELECT execution plan for CoW vs MoR."""
    for label, tbl in [("CoW", COW_TABLE), ("MoR", MOR_TABLE)]:
        print(f"\n=== [{stage}] {label} History: {tbl} ===")
        spark.sql(f"""
            SELECT version, operation, isBlindAppend, operationMetrics
            FROM (DESCRIBE HISTORY {tbl})
            ORDER BY version DESC
            LIMIT 2
        """).show(truncate=False)

        print(f"=== [{stage}] {label} SELECT Execution Plan: {tbl} ===")
        spark.sql(f"SELECT * FROM {tbl} WHERE account_type = 'SAVINGS'").explain(mode="formatted")


def run_delta_cow_mor_from_parquets(spark: SparkSession) -> None:
    """Run INSERT, UPDATE, and DELETE from Volume Parquets on CoW and MoR Delta tables."""
    # Ensure CoW has Deletion Vectors disabled and MoR has Deletion Vectors enabled
    spark.sql(f"ALTER TABLE {COW_TABLE} SET TBLPROPERTIES ('delta.enableDeletionVectors' = 'false')")
    spark.sql(f"ALTER TABLE {MOR_TABLE} SET TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')")

    # 1. INSERT from /inserts Parquet files (only rows not already present)
    inserts_df = spark.read.parquet(INSERTS_PATH)
    for tbl in (COW_TABLE, MOR_TABLE):
        dt = DeltaTable.forName(spark, tbl)
        (
            dt.alias("t")
            .merge(inserts_df.alias("s"), "t.account_id = s.account_id")
            .whenNotMatchedInsertAll()
            .execute()
        )
    _show_history_and_select_plan(spark, "AFTER INSERT")

    # 2. UPDATE from /updates_deletes/updates Parquet files
    updates_df = spark.read.parquet(UPDATES_PATH)
    for tbl in (COW_TABLE, MOR_TABLE):
        dt = DeltaTable.forName(spark, tbl)
        (
            dt.alias("t")
            .merge(updates_df.alias("s"), "t.account_id = s.account_id")
            .whenMatchedUpdate(set={
                "account_type": "s.account_type",
                "sort_code": "s.sort_code",
            })
            .execute()
        )
    _show_history_and_select_plan(spark, "AFTER UPDATE")

    # 3. DELETE from /updates_deletes/deletes Parquet files
    deletes_df = spark.read.parquet(DELETES_PATH)
    for tbl in (COW_TABLE, MOR_TABLE):
        dt = DeltaTable.forName(spark, tbl)
        (
            dt.alias("t")
            .merge(deletes_df.alias("s"), "t.account_id = s.account_id")
            .whenMatchedDelete()
            .execute()
        )
    _show_history_and_select_plan(spark, "AFTER DELETE")

    # 4. OPTIMIZE both tables to compact files & materialize deletion vectors
    for tbl in (COW_TABLE, MOR_TABLE):
        spark.sql(f"OPTIMIZE {tbl}")
    _show_history_and_select_plan(spark, "AFTER OPTIMIZE")


if __name__ == "__main__":
    spark_session = SparkSession.builder.getOrCreate()
    run_delta_cow_mor_from_parquets(spark_session)
