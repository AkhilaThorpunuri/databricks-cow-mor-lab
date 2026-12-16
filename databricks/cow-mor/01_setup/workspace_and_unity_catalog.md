# Workspace and Unity Catalog Setup

- **Catalog / Schema:** `workspace.tinitiate_sales_deltalake` (and `workspace.tinitiate_sales_iceberg` for Iceberg experiments)
- **Source Volume:** `/Volumes/workspace/tinitiate_sales_deltalake/base/accounts/`
- **Compute:** Databricks Serverless
- **Practice Tables:** `accounts_cow_lab` and `accounts_mor_lab` (`delta.enableDeletionVectors = 'true'`)
