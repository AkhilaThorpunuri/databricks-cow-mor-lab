-- Create Apache Iceberg CoW and MoR practice tables in Unity Catalog
-- Databricks Managed Iceberg uses Iceberg format-version rather than OSS write.*.mode properties:
--   - format-version = '2' -> Copy-on-Write (CoW)
--   - format-version = '3' -> Merge-on-Read (MoR) with native Iceberg v3 Deletion Vectors

CREATE SCHEMA IF NOT EXISTS workspace.tinitiate_sales_iceberg;

-- Copy-on-Write (CoW) Managed Iceberg table (format-version 2)
CREATE OR REPLACE TABLE workspace.tinitiate_sales_iceberg.accounts_cow_lab (
    account_id STRING,
    customer_id STRING,
    employer_id STRING,
    account_type STRING,
    sort_code STRING,
    open_date DATE
)
USING ICEBERG
TBLPROPERTIES ('format-version' = '2');

-- Merge-on-Read (MoR) Managed Iceberg table (format-version 3 with Deletion Vectors)
CREATE OR REPLACE TABLE workspace.tinitiate_sales_iceberg.accounts_mor_lab (
    account_id STRING,
    customer_id STRING,
    employer_id STRING,
    account_type STRING,
    sort_code STRING,
    open_date DATE
)
USING ICEBERG
TBLPROPERTIES ('format-version' = '3');
