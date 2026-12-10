-- =============================================================================
-- ChronosLedger — Payment Method Breakdown (Silver Payments Analytics)
-- Requirement: Stage 3 / Member 4 Part D
-- Run in Databricks SQL Warehouse (set your active catalog first if using Unity Catalog)
-- Example: USE CATALOG <your_catalog>;  -- or USE CATALOG hive_metastore;
-- =============================================================================

-- 1. Create or update the reusable analytical view in Gold over Silver payments
CREATE OR REPLACE VIEW gold.v_payment_method_breakdown AS
SELECT
    payment_type,
    COUNT(*) AS transaction_count,
    CAST(COALESCE(SUM(payment_value), 0.00) AS DECIMAL(18,2)) AS total_payment_value
FROM silver.payments
GROUP BY payment_type;

-- 2. Query the view with share-of-volume percentages for panel presentation
SELECT
    payment_type,
    transaction_count,
    total_payment_value,
    CAST(
        ROUND(
            100.0 * total_payment_value / NULLIF(SUM(total_payment_value) OVER (), 0),
            2
        ) AS DECIMAL(7,2)
    ) AS pct_of_total_value
FROM gold.v_payment_method_breakdown
ORDER BY total_payment_value DESC;
