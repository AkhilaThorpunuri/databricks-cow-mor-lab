# Databricks CoW vs. MoR Hands-On Student Lab (Delta Lake & Iceberg)

A step-by-step Databricks Serverless tutorial teaching **Copy-on-Write (CoW)** vs. **Merge-on-Read (MoR)** across **Delta Lake** and **Apache Iceberg** in **Unity Catalog**, using the **exact same Parquet files** for Insert, Update, and Delete.

---

## Core Concepts (Read Before Starting)

| Mode | How `UPDATE` / `DELETE` Works | Trade-off |
| :--- | :--- | :--- |
| **Copy-on-Write (CoW)** | Rewrites the entire Parquet file containing any modified/deleted row. | Slower writes (write amplification), faster reads. |
| **Merge-on-Read (MoR)** | Leaves original Parquet files intact, records removed row positions in a **Deletion Vector**, and writes only the new/updated rows to small new files. | Faster writes, slightly more work at read time until `OPTIMIZE` compacts files. |

---

## Repository Structure

```text
databricks-cow-mor-lab/
├── README.md                                  # This step-by-step student guide
├── .gitignore
├── databricks/
│   └── cow-mor/
│       ├── 01_setup/
│       │   ├── workspace_and_unity_catalog.md # Workspace, catalog, schema, and volume details
│       │   ├── ddl_deltalake_accounts.sql     # Delta Lake CoW & MoR table DDLs
│       │   └── ddl_iceberg_accounts.sql       # Managed Iceberg table DDLs
│       ├── 02_data_generator/
│       │   └── generate_accounts_data.py      # Incremental PySpark Parquet generator
│       ├── parquets_demo/
│       │   ├── inserts/                       # Mirrors UC Volume /inserts/
│       │   └── updates_deletes/               # Mirrors UC Volume /updates_deletes/
│       ├── 03_deltalake_cow_mor/
│       │   ├── delta_cow_mor_operations.py    # Delta Lake INSERT / UPDATE / DELETE + plans
│       │   └── delta_history_and_optimize.sql # DESCRIBE HISTORY, DETAIL, OPTIMIZE
│       ├── 04_iceberg_cow_mor/
│       │   └── iceberg_cow_mor_operations.py  # Iceberg INSERT / UPDATE / DELETE + plans
│       └── 05_execution_plans_and_uc/
│           ├── explain_select_plans.py        # Side-by-side EXPLAIN FORMATTED plans
│           └── unity_catalog_checks.sql       # Unity Catalog tables, properties, volume checks
└── notebooks/
    └── accounts_cow_mor_lab.py                # All-in-one interactive Databricks notebook
```

---

## Step-by-Step Instructions in Databricks Workspace

### Step 0: Import This Repository into Databricks
1. Log in to your **Databricks Workspace**.
2. In the left sidebar, click **Workspace** → open your user folder → click **Create** → **Git folder**.
3. Paste the repository URL:
   ```text
   https://github.com/AkhilaThorpunuri/databricks-cow-mor-lab
   ```
4. Click **Create Git folder**.
5. Open **`notebooks/accounts_cow_mor_lab.py`**.
6. In the top-right compute dropdown, attach **Serverless** compute.

> **Prerequisite:** Your workspace should have the catalog/schema `workspace.tinitiate_sales_deltalake` (with the `accounts` table) and the Volume `/Volumes/workspace/tinitiate_sales_deltalake/base/`. If your catalog/schema name differs, replace `workspace.tinitiate_sales_deltalake` and `workspace.tinitiate_sales_iceberg` in the notebook cells.

---

### Step 1: Create Delta Lake & Iceberg Practice Tables (Cell 1)
- **Run Cell 1** (`Shift + Enter`).
- **What it does:**
  - Creates `workspace.tinitiate_sales_deltalake.accounts_cow_lab` with `'delta.enableDeletionVectors' = 'false'` (**Copy-on-Write**).
  - Creates `workspace.tinitiate_sales_deltalake.accounts_mor_lab` with `'delta.enableDeletionVectors' = 'true'` (**Merge-on-Read**).
  - Creates `workspace.tinitiate_sales_iceberg.accounts_cow_lab` (`format-version = '2'`) and `accounts_mor_lab` (`format-version = '3'`, with automatic fallback to default Managed Iceberg if restricted by your workspace runtime).
- **Check in Unity Catalog:** Open **Catalog** in the left sidebar → click **Refresh** → verify the new tables appear under `workspace.tinitiate_sales_deltalake` and `workspace.tinitiate_sales_iceberg`. Your original `accounts` table is never modified.

---

### Step 2: Generate Insert, Update & Delete Parquets in Unity Catalog Volume (Cell 2)
- **Run Cell 2**.
- **What it does:** Generates **20 synthetic account rows** (`ACC_0001..ACC_0020`), **4 updates**, and **3 deletes**, writing Parquet files directly into your Unity Catalog Volume:
  - `/Volumes/workspace/tinitiate_sales_deltalake/base/parquets_demo/inserts/` *(appends a new batch each time you re-run Cell 2: `ACC_0021..ACC_0040`, etc.)*
  - `/Volumes/workspace/tinitiate_sales_deltalake/base/parquets_demo/updates_deletes/updates/`
  - `/Volumes/workspace/tinitiate_sales_deltalake/base/parquets_demo/updates_deletes/deletes/`
- **What to observe:** The `dbutils.fs.ls(...)` output displays the newly created `.snappy.parquet` files inside `inserts/` and the `updates/` + `deletes/` folders.

---

### Step 3: Run Delta Lake CoW vs. MoR (`INSERT`, `UPDATE`, `DELETE`) (Cell 3)
- **Run Cell 3**.
- **What it does:** Applies the Volume Parquets in three stages (**INSERT** → **UPDATE** → **DELETE**) to both `accounts_cow_lab` and `accounts_mor_lab`, printing `DESCRIBE HISTORY` and `EXPLAIN FORMATTED` after each stage.
- **What to compare in `operationMetrics`:**

| Table | Stage | Key Metrics to Look For | Meaning |
| :--- | :--- | :--- | :--- |
| `accounts_cow_lab` (CoW) | `UPDATE` | `numTargetRowsCopied: 16`, `numTargetDeletionVectorsAdded: 0` | Rewrote existing Parquet files |
| `accounts_cow_lab` (CoW) | `DELETE` | `numTargetRowsCopied: 15`, `numTargetRowsDeleted: 3`, `numTargetDeletionVectorsAdded: 0` | Rewrote existing Parquet files |
| `accounts_mor_lab` (MoR) | `UPDATE` | `numTargetRowsCopied: 0`, `numTargetDeletionVectorsAdded: 1` | No file rewrite; marked old row in Deletion Vector |
| `accounts_mor_lab` (MoR) | `DELETE` | `numTargetRowsCopied: 0`, `numTargetRowsDeleted: 3`, `numTargetDeletionVectorsAdded: 1` | No file rewrite; marked deleted rows in Deletion Vector |

---

### Step 4: Run Iceberg CoW vs. MoR on the Exact Same Parquets (Cell 4)
- **Run Cell 4**.
- **What it does:** Applies the **exact same** `inserts/`, `updates/`, and `deletes/` Volume Parquets to `workspace.tinitiate_sales_iceberg.accounts_cow_lab` and `accounts_mor_lab` using SQL `MERGE INTO`, and prints `DESCRIBE HISTORY` + `EXPLAIN FORMATTED` after each operation.
- **What to observe:** Both Iceberg tables record versions `0` (`CREATE`), `1` (`INSERT`), `2` (`UPDATE`), and `3` (`DELETE`), ending with **17 rows** (20 inserted − 3 deleted)—matching Delta Lake.

> **Managed Iceberg Note:** Databricks Unity Catalog Managed Iceberg tables reject manual OSS Iceberg write-mode `TBLPROPERTIES` (`write.delete.mode`, `write.update.mode`, `write.merge.mode`) with `MANAGED_ICEBERG_OPERATION_NOT_SUPPORTED`. Databricks Managed Iceberg manages row-level change behavior via `format-version` (`2` vs. `3`) and Unity Catalog defaults.

---

### Step 5: Inspect `SELECT` Execution Plans & Compact with `OPTIMIZE` (Cell 5)
- **Run Cell 5**.
- **What it does:** Runs `OPTIMIZE` across all 4 tables to compact small files and materialize Deletion Vectors.
- **What to observe:**
  - In `DESCRIBE HISTORY` for `accounts_mor_lab`, the `OPTIMIZE` commit shows `numDeletionVectorsRemoved: 1` and older small files compacted into clean Parquet files.
  - In the `EXPLAIN FORMATTED` output from Cells 3 & 4, observe `PhotonScan parquet`, `PreparedDeltaFileIndex` (the Unity Catalog S3 storage path), `DictionaryFilters`, and `RequiredDataFilters`.

---

### Step 6: Verify Everything in Unity Catalog (Cell 6)
- **Run Cell 6**.
- **What it does:** Runs `SHOW TABLES`, `SHOW TBLPROPERTIES`, and a 4-table `UNION ALL` row-count query.
- **Expected result:** All 4 tables return the exact same row count (`17` rows on a fresh Batch 1 run, `37` on Batch 2 after resetting tables), with verified properties:

| Table | Verified Properties (`SHOW TBLPROPERTIES`) | Mode |
| :--- | :--- | :--- |
| `tinitiate_sales_deltalake.accounts_cow_lab` | `delta.enableDeletionVectors = false` | Delta CoW |
| `tinitiate_sales_deltalake.accounts_mor_lab` | `delta.enableDeletionVectors = true` | Delta MoR |
| `tinitiate_sales_iceberg.accounts_cow_lab` | `format-version = 2` | Iceberg CoW |
| `tinitiate_sales_iceberg.accounts_mor_lab` | `format-version = 3`, `iceberg.enableDeletionVectors = true` | Iceberg MoR |

---

### Try It Again (Incremental Batch Exercise)
Re-run **Cells 2 → 3 → 4 → 6** to simulate a second data batch (`ACC_0021..ACC_0040`). Watch new Parquet files appear in `/inserts/`, new commit versions increment in `DESCRIBE HISTORY`, and all 4 tables grow to **34 rows** (40 inserted − 6 deleted)!
