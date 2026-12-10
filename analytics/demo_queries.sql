-- =============================================================================
-- ChronosLedger — Complete Evaluation & Live Demo SQL Queries
-- Covers Demo 2, Demo 3, Demo 4, and Member 4 Part F verification queries.
-- Set active catalog first in Databricks SQL Warehouse if needed:
--   USE CATALOG <your_catalog>;  -- or USE CATALOG hive_metastore;
-- =============================================================================

-- =============================================================================
-- SECTION 1: Reconciliation Status Distribution & Totals (Run after Batch 1 & Batch 2)
-- =============================================================================
SELECT
    reconciliation_status,
    COUNT(*) AS order_count,
    CAST(COALESCE(SUM(expected_total), 0.00) AS DECIMAL(18,2)) AS total_expected_revenue,
    CAST(COALESCE(SUM(paid_total), 0.00) AS DECIMAL(18,2)) AS total_paid_amount
FROM gold.fact_order_reconciliation
GROUP BY reconciliation_status
ORDER BY reconciliation_status;

-- =============================================================================
-- SECTION 2: Demo 2 — Batch 1 Pending Orders (Capture specific order_ids BEFORE Batch 2!)
-- =============================================================================
-- 2A. Total UNPAID_PENDING count
SELECT
    COUNT(*) AS unpaid_pending_count,
    CAST(COALESCE(SUM(expected_total), 0.00) AS DECIMAL(18,2)) AS pending_expected_revenue
FROM gold.fact_order_reconciliation
WHERE reconciliation_status = 'UNPAID_PENDING';

-- 2B. Sample 10 specific UNPAID_PENDING order_ids (expected_total > 0 and paid_total = 0)
-- COPY 3-5 of these order_id values before uploading Batch 2!
SELECT
    order_id,
    customer_state,
    purchase_year,
    purchase_month,
    expected_total,
    paid_total,
    reconciliation_status,
    last_updated_batch_id
FROM gold.fact_order_reconciliation
WHERE reconciliation_status = 'UNPAID_PENDING'
  AND expected_total > 0.00
  AND paid_total = 0.00
ORDER BY expected_total DESC, order_id
LIMIT 10;

-- 2C. Demo 2 (AFTER Batch 2): Track those EXACT same order_ids transitioning
-- Replace the placeholder IDs below with the IDs captured in Query 2B before the demo!
SELECT
    order_id,
    expected_total,
    paid_total,
    reconciliation_status,
    last_updated_batch_id,
    reconciled_at
FROM gold.fact_order_reconciliation
WHERE order_id IN (
    'ORD_PENDING_002'  -- replace/add real captured order_ids from Query 2B during integrated demo
)
ORDER BY order_id;

-- =============================================================================
-- SECTION 3: Demo 3 — Idempotency Baseline & Replay Comparison
-- Capture ALL rows from Query 3A & 3B BEFORE re-uploading Batch 2, then run again AFTER replay.
-- =============================================================================
-- 3A. Silver payment count & total
SELECT
    COUNT(*) AS silver_payment_rows,
    CAST(COALESCE(SUM(payment_value), 0.00) AS DECIMAL(18,2)) AS silver_payment_sum
FROM silver.payments;

-- 3B. Gold reconciliation counts & financial totals (must remain identical after Batch 2 replay!)
SELECT
    COUNT(*) AS gold_reconciliation_rows,
    COUNT(DISTINCT order_id) AS distinct_order_ids,
    CAST(COALESCE(SUM(expected_total), 0.00) AS DECIMAL(18,2)) AS total_expected_revenue,
    CAST(COALESCE(SUM(paid_total), 0.00) AS DECIMAL(18,2)) AS total_paid_amount
FROM gold.fact_order_reconciliation;

-- 3C. Confirm strict 1-row-per-order_id invariant (must ALWAYS return 0 rows)
SELECT
    order_id,
    COUNT(*) AS duplicate_count
FROM gold.fact_order_reconciliation
GROUP BY order_id
HAVING COUNT(*) > 1;

-- =============================================================================
-- SECTION 4: Demo 4 — Quarantine Audit & Orphan Payment Analysis
-- =============================================================================
-- 4A. Quarantine breakdown across all 4 tables (verifies ~2% invalid rows + error_reason)
-- Note: If Member 3 wrote Quarantine to ADLS without registering tables, replace `quarantine.<table>`
-- with `delta.\`abfss://<container>@<storage_account>.dfs.core.windows.net/quarantine/<table>\``.
SELECT 'orders' AS source_table, error_reason, COUNT(*) AS quarantined_rows
FROM quarantine.orders
GROUP BY error_reason
UNION ALL
SELECT 'order_items' AS source_table, error_reason, COUNT(*) AS quarantined_rows
FROM quarantine.order_items
GROUP BY error_reason
UNION ALL
SELECT 'payments' AS source_table, error_reason, COUNT(*) AS quarantined_rows
FROM quarantine.payments
GROUP BY error_reason
UNION ALL
SELECT 'customers' AS source_table, error_reason, COUNT(*) AS quarantined_rows
FROM quarantine.customers
GROUP BY error_reason
ORDER BY source_table, quarantined_rows DESC;

-- 4B. Orphan payment analysis in Gold (valid payments with no matching order)
SELECT
    COUNT(*) AS orphan_payment_order_count,
    CAST(COALESCE(SUM(paid_total), 0.00) AS DECIMAL(18,2)) AS orphan_paid_total
FROM gold.fact_order_reconciliation
WHERE reconciliation_status = 'ORPHAN_PAYMENT';

SELECT
    order_id,
    expected_total,
    paid_total,
    reconciliation_status,
    purchase_year,
    purchase_month
FROM gold.fact_order_reconciliation
WHERE reconciliation_status = 'ORPHAN_PAYMENT'
ORDER BY paid_total DESC
LIMIT 15;

-- =============================================================================
-- SECTION 5: Monthly State KPIs & Delivery SLA Audit
-- =============================================================================
-- 5A. Monthly State KPIs
SELECT
    purchase_year,
    purchase_month,
    customer_state,
    total_orders,
    total_expected_gmv,
    total_paid_total,
    unique_customers,
    amount_mismatch_count,
    mismatch_rate_pct,
    evaluable_delivery_count,
    late_delivery_count,
    late_delivery_rate_pct
FROM gold.agg_state_monthly_kpis
ORDER BY purchase_year DESC, purchase_month DESC, total_expected_gmv DESC
LIMIT 25;

-- 5B. Verify NULL SLA invariant (must return 0 violations)
SELECT
    COUNT(*) AS sla_null_violations
FROM gold.fact_order_reconciliation
WHERE order_delivered_customer_date IS NULL
  AND (is_late_delivery IS NOT NULL OR delivery_delay_days IS NOT NULL);

-- 5C. Verify Payment-Method Breakdown View
SELECT *
FROM gold.v_payment_method_breakdown
ORDER BY total_payment_value DESC;
