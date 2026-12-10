-- =============================================================================
-- ChronosLedger — Demo 5: Partition Pruning Proof
-- Requirement: Stage 4 / Member 4 Part E / Demo 5
-- Execute in Databricks SQL Warehouse (NOT an interactive cluster) so Query
-- Profile reports exact Bytes Scanned.
-- =============================================================================

-- IMPORTANT: Disable the SQL Warehouse result cache for fair bytes-scanned benchmarking
SET use_cached_result = false;

-- -----------------------------------------------------------------------------
-- Inspect physical table partitioning & file count first
-- -----------------------------------------------------------------------------
DESCRIBE DETAIL gold.fact_order_reconciliation;

-- Verify partitions present in the table
SHOW PARTITIONS gold.fact_order_reconciliation;

-- -----------------------------------------------------------------------------
-- Query A: Unfiltered Full-Table Scan across ALL months
-- Run this, then open Query Profile -> Scan node -> record "Bytes read / scanned"
-- -----------------------------------------------------------------------------
SELECT
    COUNT(*) AS order_count,
    CAST(SUM(paid_total) AS DECIMAL(18,2)) AS total_paid_all_months
FROM gold.fact_order_reconciliation;

-- -----------------------------------------------------------------------------
-- Query B: Partition-Pruned Scan filtered to a SINGLE purchase_year & purchase_month
-- Run this, then open Query Profile -> Scan node -> record "Bytes read / scanned"
-- -----------------------------------------------------------------------------
SELECT
    COUNT(*) AS order_count,
    CAST(SUM(paid_total) AS DECIMAL(18,2)) AS total_paid_single_month
FROM gold.fact_order_reconciliation
WHERE purchase_year = 2018
  AND purchase_month = 1;

-- -----------------------------------------------------------------------------
-- Execution Plan Inspection (verifies PartitionFilters in Spark physical plan)
-- -----------------------------------------------------------------------------
EXPLAIN FORMATTED
SELECT SUM(paid_total)
FROM gold.fact_order_reconciliation
WHERE purchase_year = 2018
  AND purchase_month = 1;

-- Formula to calculate live during Demo 5:
-- Reduction (%) = ((Full_Scan_Bytes - Filtered_Scan_Bytes) / Full_Scan_Bytes) * 100
