-- Create CoW and MoR practice tables from workspace.tinitiate_sales_deltalake.accounts
CREATE OR REPLACE TABLE workspace.tinitiate_sales_deltalake.accounts_cow_lab
AS SELECT * FROM workspace.tinitiate_sales_deltalake.accounts;

CREATE OR REPLACE TABLE workspace.tinitiate_sales_deltalake.accounts_mor_lab
TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')
AS SELECT * FROM workspace.tinitiate_sales_deltalake.accounts;
