# Workspace and Unity Catalog Setup

- **Catalog / Schema:** `workspace.tinitiate_sales_deltalake`
- **Original Tables (7):** `accounts`, `card_payments`, `credit_cards`, `customers`, `employers`, `merchants`, `salary_deposits`
- **Source Volume:** `/Volumes/workspace/tinitiate_sales_deltalake/base/accounts/`
- **Compute:** Databricks Serverless
- **`accounts` Schema (0 initial rows):** `account_id`, `customer_id`, `employer_id`, `account_type`, `sort_code`, `open_date`
- **Practice Tables Created (+2, total 9 tables):**
  - `workspace.tinitiate_sales_deltalake.accounts_cow_lab`
  - `workspace.tinitiate_sales_deltalake.accounts_mor_lab` (`delta.enableDeletionVectors = 'true'`)
