-- Unity Catalog checks across Delta Lake, Iceberg, and Volume Parquet folders
SHOW CATALOGS;
SHOW SCHEMAS IN workspace;

-- 1. Verify Delta Lake CoW and MoR lab tables
SHOW TABLES IN workspace.tinitiate_sales_deltalake LIKE '*lab*';
SHOW TBLPROPERTIES workspace.tinitiate_sales_deltalake.accounts_cow_lab;
SHOW TBLPROPERTIES workspace.tinitiate_sales_deltalake.accounts_mor_lab;

-- 2. Verify Iceberg CoW and MoR lab tables
SHOW TABLES IN workspace.tinitiate_sales_iceberg LIKE '*lab*';
SHOW TBLPROPERTIES workspace.tinitiate_sales_iceberg.accounts_cow_lab;
SHOW TBLPROPERTIES workspace.tinitiate_sales_iceberg.accounts_mor_lab;

-- 3. Confirm identical row counts across all 4 tables (same source Parquets applied)
SELECT 'delta_cow'   AS table_name, COUNT(*) AS row_count FROM workspace.tinitiate_sales_deltalake.accounts_cow_lab
UNION ALL
SELECT 'delta_mor'   AS table_name, COUNT(*) AS row_count FROM workspace.tinitiate_sales_deltalake.accounts_mor_lab
UNION ALL
SELECT 'iceberg_cow' AS table_name, COUNT(*) AS row_count FROM workspace.tinitiate_sales_iceberg.accounts_cow_lab
UNION ALL
SELECT 'iceberg_mor' AS table_name, COUNT(*) AS row_count FROM workspace.tinitiate_sales_iceberg.accounts_mor_lab;

-- 4. Verify Unity Catalog Volume Parquet folders
LIST '/Volumes/workspace/tinitiate_sales_deltalake/base/parquets_demo/inserts/';
LIST '/Volumes/workspace/tinitiate_sales_deltalake/base/parquets_demo/updates_deletes/';
