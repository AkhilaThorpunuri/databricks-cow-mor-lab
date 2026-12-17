# Databricks CoW & MoR Lab (Delta Lake & Iceberg)

End-to-end Databricks Serverless lab comparing **Copy-on-Write (CoW)** and **Merge-on-Read (MoR)** across **Delta Lake** and **Apache Iceberg** in Unity Catalog—both driven from the **exact same Unity Catalog Volume Parquets**.

## Repository Structure

```text
databricks-cow-mor-lab/
├── README.md
├── .gitignore
├── databricks/
│   └── cow-mor/
│       ├── 01_setup/
│       │   ├── workspace_and_unity_catalog.md
│       │   ├── ddl_deltalake_accounts.sql
│       │   └── ddl_iceberg_accounts.sql
│       ├── 02_data_generator/
│       │   └── generate_accounts_data.py
│       ├── parquets_demo/
│       │   ├── inserts/
│       │   └── updates_deletes/
│       ├── 03_deltalake_cow_mor/
│       │   ├── delta_cow_mor_operations.py
│       │   └── delta_history_and_optimize.sql
│       ├── 04_iceberg_cow_mor/
│       │   └── iceberg_cow_mor_operations.py
│       └── 05_execution_plans_and_uc/
│           ├── explain_select_plans.py
│           └── unity_catalog_checks.sql
└── notebooks/
    └── accounts_cow_mor_lab.py
```

## Shared Data Flow (Delta Lake & Iceberg)

1. **Setup (`01_setup/`)**
   - Delta Lake (`workspace.tinitiate_sales_deltalake`): `accounts_cow_lab` (`delta.enableDeletionVectors = 'false'`) and `accounts_mor_lab` (`delta.enableDeletionVectors = 'true'`).
   - Iceberg (`workspace.tinitiate_sales_iceberg`): `accounts_cow_lab` (`format-version = '2'` CoW) and `accounts_mor_lab` (`format-version = '3'` MoR with native v3 Deletion Vectors; falls back safely to default Managed Iceberg if restricted by runtime).
2. **Incremental Data Generator (`02_data_generator/generate_accounts_data.py`)**
   - Each run appends a new batch of **Insert Parquets** to `/Volumes/workspace/tinitiate_sales_deltalake/base/parquets_demo/inserts/` (`ACC_0001..ACC_0020`, next run `ACC_0021..`, etc.) and writes matching **Update** and **Delete** Parquets under `/Volumes/workspace/tinitiate_sales_deltalake/base/parquets_demo/updates_deletes/`.
3. **Delta Lake CoW vs MoR (`03_deltalake_cow_mor/`)**
   - Applies **INSERT**, **UPDATE**, and **DELETE** from the Volume Parquets to `accounts_cow_lab` and `accounts_mor_lab`, inspects `DESCRIBE HISTORY` (`operationMetrics`) and `EXPLAIN FORMATTED` SELECT plans, and runs `OPTIMIZE`.
4. **Iceberg CoW vs MoR (`04_iceberg_cow_mor/`)**
   - Applies the **exact same INSERT, UPDATE, and DELETE** from the same Volume Parquets to Iceberg `accounts_cow_lab` and `accounts_mor_lab`, and inspects `DESCRIBE HISTORY` and `EXPLAIN FORMATTED` SELECT plans.
5. **Execution Plans & Unity Catalog (`05_execution_plans_and_uc/`)**
   - Compares row counts, table properties, Volume contents, and `SELECT` execution plans side-by-side across all 4 tables.
6. **All-in-One Notebook (`notebooks/accounts_cow_mor_lab.py`)**
   - Run top-to-bottom on Databricks Serverless to execute the full shared-data lab in one place.

## Verified Databricks Serverless Run Results

Running `notebooks/accounts_cow_mor_lab.py` generated **20 insert rows** (`ACC_0001..ACC_0020`), **4 updates**, and **3 deletes**, leaving **17 rows** in all 4 tables:

| Table | Operation | Observed `operationMetrics` |
| :--- | :--- | :--- |
| `accounts_cow_lab` (Delta CoW) | `MERGE` UPDATE (v7) | `numTargetRowsCopied: 16`, `numTargetBytesRemoved: 2409`, `numTargetDeletionVectorsAdded: 0` |
| `accounts_cow_lab` (Delta CoW) | `MERGE` DELETE (v8) | `numTargetRowsCopied: 15`, `numTargetRowsDeleted: 3`, `numTargetBytesRemoved: 3171`, `numTargetDeletionVectorsAdded: 0` |
| `accounts_mor_lab` (Delta MoR) | `MERGE` UPDATE (v7) | `numTargetRowsCopied: 0`, `numTargetBytesRemoved: 0`, `numTargetDeletionVectorsAdded: 1` |
| `accounts_mor_lab` (Delta MoR) | `MERGE` DELETE (v9) | `numTargetRowsCopied: 0`, `numTargetRowsDeleted: 3`, `numTargetBytesRemoved: 0`, `numTargetDeletionVectorsAdded: 1` |
| `accounts_mor_lab` (Delta MoR) | `OPTIMIZE` (v8, v10) | Compacted files and removed deletion vectors (`numDeletionVectorsRemoved: 1`) |
| `tinitiate_sales_iceberg.accounts_*_lab` | `CREATE`, `INSERT`, `UPDATE`, `DELETE` (v0–v3) | Completed cleanly from the same Volume Parquets (17 final rows each) |
| `EXPLAIN FORMATTED` (`SELECT ... WHERE account_type = 'SAVINGS'`) | Physical Plan | `PhotonResultStage -> PhotonColumnarToRow -> PhotonScan parquet` with `PreparedDeltaFileIndex`, `DictionaryFilters`, and `RequiredDataFilters` |

> **Managed Iceberg Note:** Databricks Unity Catalog Managed Iceberg tables reject manual OSS Iceberg write-mode `TBLPROPERTIES` (`write.delete.mode`, `write.update.mode`, `write.merge.mode`) with `MANAGED_ICEBERG_OPERATION_NOT_SUPPORTED`. Instead, Databricks Managed Iceberg differentiates CoW vs. MoR via `format-version` (`2` for CoW, `3` for MoR with native v3 Deletion Vectors), with a safe fallback in `notebooks/accounts_cow_mor_lab.py` if a workspace runtime restricts `format-version`.
