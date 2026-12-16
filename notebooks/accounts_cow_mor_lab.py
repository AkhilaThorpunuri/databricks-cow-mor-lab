# Databricks notebook source
# MAGIC %md
# MAGIC # Databricks CoW vs MoR Lab (Delta Lake & Iceberg from the Same Volume Parquets)
# MAGIC
# MAGIC End-to-end Serverless notebook:
# MAGIC 1. Create Delta Lake CoW/MoR tables (`workspace.tinitiate_sales_deltalake`) and Iceberg CoW/MoR tables (`workspace.tinitiate_sales_iceberg`)
# MAGIC 2. Run the incremental data generator to add Insert and Updates/Deletes Parquets into Unity Catalog Volume
# MAGIC 3. Apply **INSERT**, **UPDATE**, and **DELETE** from those exact same Parquet files to **Delta Lake** CoW & MoR tables
# MAGIC 4. Apply the **exact same INSERT, UPDATE, and DELETE** to **Iceberg** CoW & MoR tables
# MAGIC 5. Compare `DESCRIBE HISTORY`, row counts, and `EXPLAIN FORMATTED` SELECT execution plans across all 4 tables

# COMMAND ----------

# 1. Create Delta Lake CoW/MoR and Iceberg CoW/MoR practice tables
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

spark.sql("""
CREATE OR REPLACE TABLE workspace.tinitiate_sales_iceberg.accounts_cow_lab (
    account_id STRING,
    customer_id STRING,
    employer_id STRING,
    account_type STRING,
    sort_code STRING,
    open_date DATE
)
USING ICEBERG
""")

spark.sql("""
CREATE OR REPLACE TABLE workspace.tinitiate_sales_iceberg.accounts_mor_lab (
    account_id STRING,
    customer_id STRING,
    employer_id STRING,
    account_type STRING,
    sort_code STRING,
    open_date DATE
)
USING ICEBERG
""")

# COMMAND ----------

# 2. Run incremental data generator -> adds Insert Parquets and Updates/Deletes Parquets to Unity Catalog Volume
from datetime import date, timedelta
import random
from pyspark.sql.types import DateType, StringType, StructField, StructType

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

# 3. Delta Lake CoW & MoR: INSERT, UPDATE, DELETE from the Volume Parquets
from delta.tables import DeltaTable

delta_cow = "workspace.tinitiate_sales_deltalake.accounts_cow_lab"
delta_mor = "workspace.tinitiate_sales_deltalake.accounts_mor_lab"

inserts_df = spark.read.parquet(inserts_path)
updates_df = spark.read.parquet(updates_path)
deletes_df = spark.read.parquet(deletes_path)

for tbl in (delta_cow, delta_mor):
    # INSERT
    DeltaTable.forName(spark, tbl).alias("t").merge(
        inserts_df.alias("s"), "t.account_id = s.account_id"
    ).whenNotMatchedInsertAll().execute()

    # UPDATE
    DeltaTable.forName(spark, tbl).alias("t").merge(
        updates_df.alias("s"), "t.account_id = s.account_id"
    ).whenMatchedUpdate(set={"account_type": "s.account_type", "sort_code": "s.sort_code"}).execute()

    # DELETE
    DeltaTable.forName(spark, tbl).alias("t").merge(
        deletes_df.alias("s"), "t.account_id = s.account_id"
    ).whenMatchedDelete().execute()

for tbl in (delta_cow, delta_mor):
    print("=== Delta History:", tbl, "| Rows:", spark.table(tbl).count())
    display(spark.sql(f"SELECT version, operation, isBlindAppend, operationMetrics FROM (DESCRIBE HISTORY {tbl}) ORDER BY version DESC LIMIT 5"))

# COMMAND ----------

# 4. Iceberg CoW & MoR: Exact same INSERT, UPDATE, DELETE from the same Volume Parquets
iceberg_cow = "workspace.tinitiate_sales_iceberg.accounts_cow_lab"
iceberg_mor = "workspace.tinitiate_sales_iceberg.accounts_mor_lab"

inserts_df.createOrReplaceTempView("_tmp_accounts_inserts")
updates_df.createOrReplaceTempView("_tmp_accounts_updates")
deletes_df.createOrReplaceTempView("_tmp_accounts_deletes")

for tbl in (iceberg_cow, iceberg_mor):
    # INSERT
    spark.sql(f"""
        MERGE INTO {tbl} AS t
        USING _tmp_accounts_inserts AS s
        ON t.account_id = s.account_id
        WHEN NOT MATCHED THEN INSERT *
    """)

    # UPDATE
    spark.sql(f"""
        MERGE INTO {tbl} AS t
        USING _tmp_accounts_updates AS s
        ON t.account_id = s.account_id
        WHEN MATCHED THEN UPDATE SET
            t.account_type = s.account_type,
            t.sort_code = s.sort_code
    """)

    # DELETE
    spark.sql(f"""
        MERGE INTO {tbl} AS t
        USING _tmp_accounts_deletes AS s
        ON t.account_id = s.account_id
        WHEN MATCHED THEN DELETE
    """)

for tbl in (iceberg_cow, iceberg_mor):
    print("=== Iceberg History:", tbl, "| Rows:", spark.table(tbl).count())
    display(spark.sql(f"DESCRIBE HISTORY {tbl}"))

# COMMAND ----------

# 5. Compare SELECT execution plans across all 4 tables (Delta CoW/MoR & Iceberg CoW/MoR)
for label, tbl in [
    ("Delta Lake CoW", delta_cow),
    ("Delta Lake MoR", delta_mor),
    ("Iceberg CoW",    iceberg_cow),
    ("Iceberg MoR",    iceberg_mor),
]:
    print(f"\n==================== {label}: {tbl} (rows={spark.table(tbl).count()}) ====================")
    spark.sql(f"SELECT * FROM {tbl} WHERE account_type = 'SAVINGS'").explain(mode="formatted")

# COMMAND ----------

# 6. OPTIMIZE Delta & Iceberg tables to compact files & materialize deletion vectors
for tbl in (delta_cow, delta_mor, iceberg_cow, iceberg_mor):
    spark.sql(f"OPTIMIZE {tbl}")

display(spark.sql(f"SELECT version, operation, operationMetrics FROM (DESCRIBE HISTORY {delta_mor}) ORDER BY version DESC LIMIT 5"))

# COMMAND ----------

# 7. Unity Catalog verification checks (tables, properties, and row counts)
display(spark.sql("SHOW TABLES IN workspace.tinitiate_sales_deltalake LIKE '*lab*'"))
display(spark.sql("SHOW TABLES IN workspace.tinitiate_sales_iceberg LIKE '*lab*'"))
display(spark.sql("""
    SELECT 'delta_cow'   AS table_name, COUNT(*) AS row_count FROM workspace.tinitiate_sales_deltalake.accounts_cow_lab
    UNION ALL
    SELECT 'delta_mor'   AS table_name, COUNT(*) AS row_count FROM workspace.tinitiate_sales_deltalake.accounts_mor_lab
    UNION ALL
    SELECT 'iceberg_cow' AS table_name, COUNT(*) AS row_count FROM workspace.tinitiate_sales_iceberg.accounts_cow_lab
    UNION ALL
    SELECT 'iceberg_mor' AS table_name, COUNT(*) AS row_count FROM workspace.tinitiate_sales_iceberg.accounts_mor_lab
"""))
