-- Verify lab tables in workspace.tinitiate_sales_deltalake (table count increased from 7 to 9)
SHOW TABLES IN workspace.tinitiate_sales_deltalake LIKE '*lab*';

SELECT COUNT(*) AS cow_rows FROM workspace.tinitiate_sales_deltalake.accounts_cow_lab;
SELECT COUNT(*) AS mor_rows FROM workspace.tinitiate_sales_deltalake.accounts_mor_lab;
