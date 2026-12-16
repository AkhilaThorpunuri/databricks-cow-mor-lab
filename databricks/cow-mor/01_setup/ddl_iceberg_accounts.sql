-- Create Apache Iceberg practice tables in Unity Catalog
-- Note: Databricks Managed Iceberg tables do not allow manually setting OSS Iceberg
-- write-mode properties (write.delete.mode / write.update.mode / write.merge.mode);
-- Unity Catalog manages row-level change behavior automatically.

CREATE SCHEMA IF NOT EXISTS workspace.tinitiate_sales_iceberg;

CREATE OR REPLACE TABLE workspace.tinitiate_sales_iceberg.accounts_cow_lab (
    account_id STRING,
    customer_id STRING,
    employer_id STRING,
    account_type STRING,
    sort_code STRING,
    open_date DATE
)
USING ICEBERG;

CREATE OR REPLACE TABLE workspace.tinitiate_sales_iceberg.accounts_mor_lab (
    account_id STRING,
    customer_id STRING,
    employer_id STRING,
    account_type STRING,
    sort_code STRING,
    open_date DATE
)
USING ICEBERG;
