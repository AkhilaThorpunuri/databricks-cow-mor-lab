# Databricks notebook source
# MAGIC %md
# MAGIC # Databricks CoW vs MoR Lab (Delta Lake & Iceberg from the Same Volume Parquets)
# MAGIC
# MAGIC End-to-end Serverless notebook:
# MAGIC 1. Create Delta Lake CoW/MoR tables (`workspace.tinitiate_sales_deltalake`) and Iceberg CoW/MoR tables (`workspace.tinitiate_sales_iceberg`)
# MAGIC 2. Run the incremental data generator to add Insert and Updates/Deletes Parquets into Unity Catalog Volume
# MAGIC 3. Apply **INSERT**, **UPDATE**, and **DELETE** from those exact same Parquet files to **Delta Lake** CoW & MoR tables (inspecting `DESCRIBE HISTORY` + `EXPLAIN FORMATTED` after each operation)
# MAGIC 4. Apply the **exact same INSERT, UPDATE, and DELETE** to **Iceberg** CoW & MoR tables (inspecting `DESCRIBE HISTORY` + `EXPLAIN FORMATTED` after each operation)
# MAGIC 5. Run `OPTIMIZE` and Unity Catalog verification checks across all 4 tables

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1: Create Delta Lake & Iceberg CoW / MoR Practice Tables
# MAGIC - **`accounts_cow_lab` (Delta CoW):** Explicitly disables Deletion Vectors (`'delta.enableDeletionVectors' = 'false'`) so updates and deletes rewrite Parquet files.
# MAGIC - **`accounts_mor_lab` (Delta MoR):** Enables Deletion Vectors (`'delta.enableDeletionVectors' = 'true'`) so updates and deletes avoid full file rewrites.
# MAGIC - **Iceberg tables:** Configures `format-version = '2'` (CoW) and `format-version = '3'` (MoR with v3 Deletion Vectors), with an automatic fallback to default Managed Iceberg if restricted by your runtime.

# COMMAND ----------

# 1. Create Delta Lake CoW/MoR and Iceberg CoW/MoR practice tables
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    spark: Any
    dbutils: Any

    def display(obj: Any) -> None: ...

spark.sql("""
CREATE OR REPLACE TABLE workspace.tinitiate_sales_deltalake.accounts_cow_lab
TBLPROPERTIES ('delta.enableDeletionVectors' = 'false')
AS SELECT * FROM workspace.tinitiate_sales_deltalake.accounts WHERE 1 = 0
""")

spark.sql("""
CREATE OR REPLACE TABLE workspace.tinitiate_sales_deltalake.accounts_mor_lab
TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')
AS SELECT * FROM workspace.tinitiate_sales_deltalake.accounts WHERE 1 = 0
""")

spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.tinitiate_sales_iceberg")


def create_iceberg_table(table_name: str, format_version: str) -> None:
    """Create a Managed Iceberg table with the requested format-version (2=CoW, 3=MoR),
    falling back to default Managed Iceberg if the workspace runtime restricts format-version.
    """
    base_ddl = f"""
    CREATE OR REPLACE TABLE {table_name} (
        account_id STRING,
        customer_id STRING,
        employer_id STRING,
        account_type STRING,
        sort_code STRING,
        open_date DATE
    )
    USING ICEBERG
    """
    try:
        spark.sql(f"{base_ddl} TBLPROPERTIES ('format-version' = '{format_version}')")
        print(f"Created {table_name} with Iceberg format-version = {format_version}")
    except Exception as exc:
        print(f"format-version={format_version} not supported on this runtime ({exc}); creating default Managed Iceberg table.")
        spark.sql(base_ddl)


create_iceberg_table("workspace.tinitiate_sales_iceberg.accounts_cow_lab", "2")
create_iceberg_table("workspace.tinitiate_sales_iceberg.accounts_mor_lab", "3")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2: Generate Insert, Update & Delete Parquets in Unity Catalog Volume
# MAGIC Each time you run this cell, it:
# MAGIC 1. Appends **20 new rows** (`ACC_0001..ACC_0020`, then `ACC_0021..ACC_0040`, etc.) to `/Volumes/workspace/tinitiate_sales_deltalake/base/parquets_demo/inserts/`.
# MAGIC 2. Writes **4 UPDATE rows** and **3 DELETE rows** for this batch into `.../updates_deletes/updates/` and `.../updates_deletes/deletes/`.
# MAGIC
# MAGIC **What to look for:** Confirm `.snappy.parquet` files appear under `inserts/` and both `updates/` and `deletes/` subfolders are listed.

# COMMAND ----------

# 2. Run incremental data generator -> adds Insert Parquets and Updates/Deletes Parquets to Unity Catalog Volume
from datetime import date, timedelta
import random
from pyspark.sql.types import DateType, StringType, StructField, StructType  # type: ignore

volume_base = "/Volumes/workspace/tinitiate_sales_deltalake/base/parquets_demo"
inserts_path = f"{volume_base}/inserts"
updates_path = f"{volume_base}/updates_deletes/updates"
deletes_path = f"{volume_base}/updates_deletes/deletes"

ACCOUNT_TYPES = ["CHECKING", "SAVINGS", "ISA"]
SORT_CODES = ["10-20-30", "20-00-00", "40-47-84", "60-16-13"]

accounts_schema = StructType([
    StructField("account_id", StringType(), False),
    StructField("customer_id", StringType(), False),
    StructField("employer_id", StringType(), False),
    StructField("account_type", StringType(), False),
    StructField("sort_code", StringType(), False),
    StructField("open_date", DateType(), False),
])
cdc_schema = StructType(accounts_schema.fields + [StructField("op_type", StringType(), False)])

try:
    start_index = spark.read.parquet(inserts_path).count() + 1
except Exception:
    start_index = 1

num_rows, num_updates, num_deletes = 20, 4, 3
rng = random.Random(42 + start_index)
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
        r[0], r[1], r[2],
        rng.choice([t for t in ACCOUNT_TYPES if t != r[3]]),
        rng.choice(SORT_CODES),
        r[5],
        "UPDATE",
    )
    for r in insert_rows[:num_updates]
]
delete_rows = [(*r, "DELETE") for r in insert_rows[num_updates : num_updates + num_deletes]]

spark.createDataFrame(insert_rows, schema=accounts_schema).write.mode("append").parquet(inserts_path)
spark.createDataFrame(update_rows, schema=cdc_schema).write.mode("overwrite").parquet(updates_path)
spark.createDataFrame(delete_rows, schema=cdc_schema).write.mode("overwrite").parquet(deletes_path)

print(f"Added {num_rows} insert rows (ACC_{start_index:04d}..ACC_{start_index + num_rows - 1:04d})")
display(dbutils.fs.ls(inserts_path))
display(dbutils.fs.ls(f"{volume_base}/updates_deletes"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3: Delta Lake CoW vs. MoR (`INSERT`, `UPDATE`, `DELETE`)
# MAGIC Applies the Volume Parquets in three stages (**INSERT → UPDATE → DELETE**) and displays `DESCRIBE HISTORY` + `EXPLAIN FORMATTED` after each stage.
# MAGIC
# MAGIC **What to compare in `operationMetrics`:**
# MAGIC - **CoW (`accounts_cow_lab`):** `numTargetRowsCopied > 0`, `numTargetDeletionVectorsAdded = 0` (rewrote Parquet files).
# MAGIC - **MoR (`accounts_mor_lab`):** `numTargetRowsCopied = 0`, `numTargetDeletionVectorsAdded = 1` (used Deletion Vectors without rewriting base files).

# COMMAND ----------

# 3. Delta Lake CoW & MoR: Per-operation INSERT, UPDATE, DELETE + History & SELECT Execution Plans
from delta.tables import DeltaTable  # type: ignore

delta_cow = "workspace.tinitiate_sales_deltalake.accounts_cow_lab"
delta_mor = "workspace.tinitiate_sales_deltalake.accounts_mor_lab"

inserts_df = spark.read.parquet(inserts_path)
updates_df = spark.read.parquet(updates_path)
deletes_df = spark.read.parquet(deletes_path)


def inspect_delta_stage(stage: str) -> None:
    for label, tbl in [("Delta CoW", delta_cow), ("Delta MoR", delta_mor)]:
        print(f"\n=== [{stage}] {label}: {tbl} (rows={spark.table(tbl).count()}) ===")
        display(spark.sql(f"""
            SELECT version, operation, isBlindAppend, operationMetrics
            FROM (DESCRIBE HISTORY {tbl})
            ORDER BY version DESC
            LIMIT 2
        """))
        spark.sql(f"SELECT * FROM {tbl} WHERE account_type = 'SAVINGS'").explain(mode="formatted")


# Step 3a: INSERT from /inserts Parquets
for tbl in (delta_cow, delta_mor):
    DeltaTable.forName(spark, tbl).alias("t").merge(
        inserts_df.alias("s"), "t.account_id = s.account_id"
    ).whenNotMatchedInsertAll().execute()
inspect_delta_stage("AFTER INSERT")

# Step 3b: UPDATE from /updates_deletes/updates Parquets
for tbl in (delta_cow, delta_mor):
    DeltaTable.forName(spark, tbl).alias("t").merge(
        updates_df.alias("s"), "t.account_id = s.account_id"
    ).whenMatchedUpdate(set={"account_type": "s.account_type", "sort_code": "s.sort_code"}).execute()
inspect_delta_stage("AFTER UPDATE")

# Step 3c: DELETE from /updates_deletes/deletes Parquets
for tbl in (delta_cow, delta_mor):
    DeltaTable.forName(spark, tbl).alias("t").merge(
        deletes_df.alias("s"), "t.account_id = s.account_id"
    ).whenMatchedDelete().execute()
inspect_delta_stage("AFTER DELETE")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 4: Apache Iceberg CoW vs. MoR on the Exact Same Parquets
# MAGIC Runs the **exact same INSERT, UPDATE, and DELETE** batches from the Unity Catalog Volume Parquets against `workspace.tinitiate_sales_iceberg.accounts_cow_lab` and `accounts_mor_lab`.
# MAGIC
# MAGIC **What to look for:** Both Iceberg tables advance through versions `0 → 1 → 2 → 3` and end with the exact same row count (`17` rows on Batch 1) as Delta Lake.

# COMMAND ----------

# 4. Iceberg CoW & MoR: Exact same per-operation INSERT, UPDATE, DELETE + History & SELECT Execution Plans
iceberg_cow = "workspace.tinitiate_sales_iceberg.accounts_cow_lab"
iceberg_mor = "workspace.tinitiate_sales_iceberg.accounts_mor_lab"

inserts_df.createOrReplaceTempView("_tmp_accounts_inserts")
updates_df.createOrReplaceTempView("_tmp_accounts_updates")
deletes_df.createOrReplaceTempView("_tmp_accounts_deletes")


def inspect_iceberg_stage(stage: str) -> None:
    for label, tbl in [("Iceberg CoW (v2)", iceberg_cow), ("Iceberg MoR (v3)", iceberg_mor)]:
        print(f"\n=== [{stage}] {label}: {tbl} (rows={spark.table(tbl).count()}) ===")
        display(spark.sql(f"DESCRIBE HISTORY {tbl}"))
        spark.sql(f"SELECT * FROM {tbl} WHERE account_type = 'SAVINGS'").explain(mode="formatted")


# Step 4a: INSERT from /inserts Parquets
for tbl in (iceberg_cow, iceberg_mor):
    spark.sql(f"""
        MERGE INTO {tbl} AS t
        USING _tmp_accounts_inserts AS s
        ON t.account_id = s.account_id
        WHEN NOT MATCHED THEN INSERT *
    """)
inspect_iceberg_stage("AFTER INSERT")

# Step 4b: UPDATE from /updates_deletes/updates Parquets
for tbl in (iceberg_cow, iceberg_mor):
    spark.sql(f"""
        MERGE INTO {tbl} AS t
        USING _tmp_accounts_updates AS s
        ON t.account_id = s.account_id
        WHEN MATCHED THEN UPDATE SET
            t.account_type = s.account_type,
            t.sort_code = s.sort_code
    """)
inspect_iceberg_stage("AFTER UPDATE")

# Step 4c: DELETE from /updates_deletes/deletes Parquets
for tbl in (iceberg_cow, iceberg_mor):
    spark.sql(f"""
        MERGE INTO {tbl} AS t
        USING _tmp_accounts_deletes AS s
        ON t.account_id = s.account_id
        WHEN MATCHED THEN DELETE
    """)
inspect_iceberg_stage("AFTER DELETE")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 5: Compact Files & Materialize Deletion Vectors (`OPTIMIZE`)
# MAGIC Runs `OPTIMIZE` across all 4 tables. In `DESCRIBE HISTORY` for `accounts_mor_lab`, check for `numDeletionVectorsRemoved: 1` as small files and deletion vectors are compacted into clean Parquet files.

# COMMAND ----------

# 5. OPTIMIZE Delta & Iceberg tables to compact files & materialize deletion vectors
for tbl in (delta_cow, delta_mor, iceberg_cow, iceberg_mor):
    spark.sql(f"OPTIMIZE {tbl}")

display(spark.sql(f"SELECT version, operation, operationMetrics FROM (DESCRIBE HISTORY {delta_mor}) ORDER BY version DESC LIMIT 5"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 6: Unity Catalog Verification Checks
# MAGIC Confirms all 4 practice tables exist in Unity Catalog, displays their `TBLPROPERTIES`, and verifies identical final row counts across Delta Lake and Iceberg (`17` rows after Batch 1, `34` rows after Batch 2, etc.).

# COMMAND ----------

# 6. Unity Catalog verification checks (tables, properties, and row counts)
display(spark.sql("SHOW TABLES IN workspace.tinitiate_sales_deltalake LIKE '*lab*'"))
display(spark.sql("SHOW TABLES IN workspace.tinitiate_sales_iceberg LIKE '*lab*'"))

for tbl in (delta_cow, delta_mor, iceberg_cow, iceberg_mor):
    print(f"=== TBLPROPERTIES: {tbl} ===")
    display(spark.sql(f"SHOW TBLPROPERTIES {tbl}"))

display(spark.sql("""
    SELECT 'delta_cow'   AS table_name, COUNT(*) AS row_count FROM workspace.tinitiate_sales_deltalake.accounts_cow_lab
    UNION ALL
    SELECT 'delta_mor'   AS table_name, COUNT(*) AS row_count FROM workspace.tinitiate_sales_deltalake.accounts_mor_lab
    UNION ALL
    SELECT 'iceberg_cow' AS table_name, COUNT(*) AS row_count FROM workspace.tinitiate_sales_iceberg.accounts_cow_lab
    UNION ALL
    SELECT 'iceberg_mor' AS table_name, COUNT(*) AS row_count FROM workspace.tinitiate_sales_iceberg.accounts_mor_lab
"""))
