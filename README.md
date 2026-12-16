# Databricks CoW & MoR Lab

Practice work performed in Databricks Serverless on `workspace.tinitiate_sales_deltalake`.

## Repository Structure

```text
databricks-cow-mor-lab/
├── README.md
├── .gitignore
├── databricks/
│   └── cow-mor/
│       ├── 01_setup/
│       │   ├── workspace_and_unity_catalog.md
│       │   └── ddl_deltalake_accounts.sql
│       ├── 02_deltalake_cow_mor/
│       │   ├── delta_cow_mor_operations.py
│       │   └── delta_history_and_optimize.sql
│       └── 03_unity_catalog_checks/
│           └── unity_catalog_checks.sql
└── notebooks/
    └── accounts_cow_mor_lab.py
```

## What Was Done in Databricks

1. Inspected `workspace.tinitiate_sales_deltalake.accounts` (`account_id`, `customer_id`, `employer_id`, `account_type`, `sort_code`, `open_date`, 0 rows).
2. Created two Delta Lake practice tables in `workspace.tinitiate_sales_deltalake` (table count increased from 7 to 9; original 7 tables and `/Volumes/workspace/tinitiate_sales_deltalake/base/accounts/` remained untouched):
   - `accounts_cow_lab`
   - `accounts_mor_lab` (`delta.enableDeletionVectors = 'true'`)
3. Seeded 3 sample rows (`ACC_001`, `ACC_002`, `ACC_003`) into both lab tables (Version 1).
4. Updated `account_type` for `ACC_001` in both tables (`SAVINGS_COW` and `SAVINGS_MOR`) (Version 2) and observed auto `OPTIMIZE` compaction (Version 3).
5. Inspected `DESCRIBE HISTORY` and `operationMetrics` on both tables:
   - **Version 2 (`UPDATE`):** `numRemovedFiles: 0`, `numRemovedBytes: 0`, `numCopiedRows: 0`, `numDeletionVectorsAdded: 1`, `isBlindAppend: false`
   - **Version 3 (`OPTIMIZE`, `auto: true`):** `numRemovedFiles: 2`, `numRemovedBytes: 4863`, `numDeletionVectorsRemoved: 1`
