-- Create Delta Lake CoW and MoR practice tables in Unity Catalog
-- Explicitly disable Deletion Vectors on accounts_cow_lab so Databricks Serverless
-- demonstrates true Copy-on-Write (file rewrites) vs Merge-on-Read (Deletion Vectors).

CREATE OR REPLACE TABLE workspace.tinitiate_sales_deltalake.accounts_cow_lab
TBLPROPERTIES ('delta.enableDeletionVectors' = 'false')
AS SELECT * FROM workspace.tinitiate_sales_deltalake.accounts WHERE 1 = 0;

CREATE OR REPLACE TABLE workspace.tinitiate_sales_deltalake.accounts_mor_lab
TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')
AS SELECT * FROM workspace.tinitiate_sales_deltalake.accounts WHERE 1 = 0;
