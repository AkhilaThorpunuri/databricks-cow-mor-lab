-- Compare Delta Lake transaction history & operationMetrics across INSERT, UPDATE, DELETE, and OPTIMIZE
SELECT version, timestamp, operation, isBlindAppend, operationMetrics
FROM (DESCRIBE HISTORY workspace.tinitiate_sales_deltalake.accounts_cow_lab)
ORDER BY version DESC
LIMIT 6;

SELECT version, timestamp, operation, isBlindAppend, operationMetrics
FROM (DESCRIBE HISTORY workspace.tinitiate_sales_deltalake.accounts_mor_lab)
ORDER BY version DESC
LIMIT 6;

-- Inspect storage details and file counts
DESCRIBE DETAIL workspace.tinitiate_sales_deltalake.accounts_cow_lab;
DESCRIBE DETAIL workspace.tinitiate_sales_deltalake.accounts_mor_lab;

-- Compact files and clean up Deletion Vectors
OPTIMIZE workspace.tinitiate_sales_deltalake.accounts_cow_lab;
OPTIMIZE workspace.tinitiate_sales_deltalake.accounts_mor_lab;
