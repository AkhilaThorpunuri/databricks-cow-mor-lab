"""Delta Lake CoW and MoR operations run on Databricks Serverless."""

# 1. Inspect source accounts table
df = spark.table("workspace.tinitiate_sales_deltalake.accounts")
df.printSchema()
display(df.limit(10))

# 2. Create CoW and MoR practice tables (Version 0)
spark.sql("""
CREATE OR REPLACE TABLE workspace.tinitiate_sales_deltalake.accounts_cow_lab
AS SELECT * FROM workspace.tinitiate_sales_deltalake.accounts
""")

spark.sql("""
CREATE OR REPLACE TABLE workspace.tinitiate_sales_deltalake.accounts_mor_lab
TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')
AS SELECT * FROM workspace.tinitiate_sales_deltalake.accounts
""")

# 3. Seed 3 sample rows into both lab tables (Version 1)
seed_sql = """
INSERT INTO {tbl} VALUES
    ('ACC_001', 'CUST_101', 'EMP_201', 'CHECKING', '10-20-30', DATE '2025-01-15'),
    ('ACC_002', 'CUST_102', 'EMP_202', 'SAVINGS', '10-20-31', DATE '2025-02-10'),
    ('ACC_003', 'CUST_103', 'EMP_203', 'CHECKING', '10-20-32', DATE '2025-03-05')
"""
spark.sql(seed_sql.format(tbl="workspace.tinitiate_sales_deltalake.accounts_cow_lab"))
spark.sql(seed_sql.format(tbl="workspace.tinitiate_sales_deltalake.accounts_mor_lab"))
display(spark.table("workspace.tinitiate_sales_deltalake.accounts_mor_lab"))

# 4. Run UPDATE on ACC_001 in both tables (Version 2)
spark.sql("""
UPDATE workspace.tinitiate_sales_deltalake.accounts_cow_lab
SET account_type = 'SAVINGS_COW'
WHERE account_id = 'ACC_001'
""")

spark.sql("""
UPDATE workspace.tinitiate_sales_deltalake.accounts_mor_lab
SET account_type = 'SAVINGS_MOR'
WHERE account_id = 'ACC_001'
""")

# 5. Inspect Delta history (Version 2 UPDATE and Version 3 auto OPTIMIZE)
display(spark.sql("DESCRIBE HISTORY workspace.tinitiate_sales_deltalake.accounts_cow_lab LIMIT 2"))
display(spark.sql("DESCRIBE HISTORY workspace.tinitiate_sales_deltalake.accounts_mor_lab LIMIT 2"))
