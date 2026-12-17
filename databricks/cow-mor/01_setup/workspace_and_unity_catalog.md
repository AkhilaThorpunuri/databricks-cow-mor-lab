# Workspace and Unity Catalog Setup

- **Catalog / Schemas:**
  - `workspace.tinitiate_sales_deltalake` (Delta Lake CoW & MoR tables)
  - `workspace.tinitiate_sales_iceberg` (Apache Iceberg CoW & MoR tables)
- **Original Tables in `tinitiate_sales_deltalake` (7):** `accounts`, `card_payments`, `credit_cards`, `customers`, `employers`, `merchants`, `salary_deposits`
- **Shared Unity Catalog Volume Parquets (used for both Delta Lake & Iceberg):**
  - `/Volumes/workspace/tinitiate_sales_deltalake/base/parquets_demo/inserts/`
  - `/Volumes/workspace/tinitiate_sales_deltalake/base/parquets_demo/updates_deletes/updates/`
  - `/Volumes/workspace/tinitiate_sales_deltalake/base/parquets_demo/updates_deletes/deletes/`
- **Compute:** Databricks Serverless
- **Schema (`accounts`):** `account_id`, `customer_id`, `employer_id`, `account_type`, `sort_code`, `open_date`
- **Practice Tables:**
  - `workspace.tinitiate_sales_deltalake.accounts_cow_lab` (`delta.enableDeletionVectors = 'false'`)
  - `workspace.tinitiate_sales_deltalake.accounts_mor_lab` (`delta.enableDeletionVectors = 'true'`)
  - `workspace.tinitiate_sales_iceberg.accounts_cow_lab` (`USING ICEBERG`, `'format-version' = '2'` CoW)
  - `workspace.tinitiate_sales_iceberg.accounts_mor_lab` (`USING ICEBERG`, `'format-version' = '3'` MoR with v3 Deletion Vectors)
