# Databricks notebook source
# MAGIC %md
# MAGIC # Step 3 (Member 4): Gold Monthly State KPIs & Payment Breakdown View
# MAGIC
# MAGIC Recomputes affected `(purchase_year, purchase_month)` partitions in `gold.agg_state_monthly_kpis`
# MAGIC directly from `gold.fact_order_reconciliation`, and creates `gold.v_payment_method_breakdown`
# MAGIC from `silver.payments`.
# MAGIC
# MAGIC **Key Guarantees:**
# MAGIC 1. Recomputes complete affected monthly partitions using Delta `replaceWhere` (never blindly adds increments).
# MAGIC 2. Uses `COUNT(DISTINCT customer_unique_id)` for repeat-buyer-accurate unique customer counts.
# MAGIC 3. Excludes `ORPHAN_PAYMENT` rows from state-level actual order KPIs (while keeping them visible in `fact_order_reconciliation`).
# MAGIC 4. Evaluates `late_delivery_rate_pct` using `COUNT(is_late_delivery)` as denominator so undelivered `NULL` rows do not skew rates.

# COMMAND ----------

dbutils.widgets.text("catalog_name", "", "Catalog Name (blank = auto-detect)")
dbutils.widgets.text("silver_schema", "silver", "Silver Schema")
dbutils.widgets.text("gold_schema", "gold", "Gold Schema")
dbutils.widgets.text("batch_id", "ALL", "Batch ID (e.g., batch_001, batch_002, or ALL)")
dbutils.widgets.dropdown("recompute_mode", "affected_partitions", ["affected_partitions", "full"], "Recompute Mode")

requested_catalog = dbutils.widgets.get("catalog_name").strip()
silver_schema = dbutils.widgets.get("silver_schema").strip()
gold_schema = dbutils.widgets.get("gold_schema").strip()
batch_id = dbutils.widgets.get("batch_id").strip() or "ALL"
recompute_mode = dbutils.widgets.get("recompute_mode").strip().lower()

catalog_name = requested_catalog if requested_catalog else spark.sql("SELECT current_catalog()").collect()[0][0]
silver_fqn = f"`{catalog_name}`.`{silver_schema}`"
gold_fqn = f"`{catalog_name}`.`{gold_schema}`"
gold_table_name = f"`{catalog_name}`.`{gold_schema}`.agg_state_monthly_kpis"

print(f"Running Monthly KPIs | catalog={catalog_name} | batch_id={batch_id} | mode={recompute_mode}")

# COMMAND ----------

# 1. Ensure target Delta table exists
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {gold_fqn}.agg_state_monthly_kpis (
    purchase_year INT NOT NULL,
    purchase_month INT NOT NULL,
    customer_state STRING NOT NULL,
    total_orders BIGINT NOT NULL,
    total_expected_gmv DECIMAL(18,2) NOT NULL,
    total_paid_total DECIMAL(18,2) NOT NULL,
    unique_customers BIGINT NOT NULL,
    amount_mismatch_count BIGINT NOT NULL,
    mismatch_rate_pct DECIMAL(7,2) NOT NULL,
    evaluable_delivery_count BIGINT NOT NULL,
    late_delivery_count BIGINT NOT NULL,
    late_delivery_rate_pct DECIMAL(7,2),
    updated_at TIMESTAMP NOT NULL
)
USING DELTA
PARTITIONED BY (purchase_year, purchase_month)
""")

# COMMAND ----------

# 2. Identify affected (purchase_year, purchase_month) partitions for actual orders
if recompute_mode == "full" or batch_id.upper() == "ALL":
    partitions_df = spark.sql(f"""
        SELECT DISTINCT purchase_year, purchase_month
        FROM {gold_fqn}.fact_order_reconciliation
        WHERE reconciliation_status != 'ORPHAN_PAYMENT'
          AND customer_state IS NOT NULL
          AND purchase_year > 0
          AND purchase_month > 0
        ORDER BY purchase_year, purchase_month
    """)
else:
    escaped_batch = batch_id.replace("'", "''")
    partitions_df = spark.sql(f"""
        SELECT DISTINCT purchase_year, purchase_month
        FROM {gold_fqn}.fact_order_reconciliation
        WHERE last_updated_batch_id = '{escaped_batch}'
          AND reconciliation_status != 'ORPHAN_PAYMENT'
          AND customer_state IS NOT NULL
          AND purchase_year > 0
          AND purchase_month > 0
        ORDER BY purchase_year, purchase_month
    """)

affected_partitions = [(int(r["purchase_year"]), int(r["purchase_month"])) for r in partitions_df.collect()]
print(f"Affected KPI partitions to recompute: {affected_partitions}")

# COMMAND ----------

# 3. Recompute full monthly state KPIs for ONLY affected partitions and atomically overwrite via replaceWhere
if affected_partitions:
    partition_predicates = [
        f"(purchase_year = {yr} AND purchase_month = {mo})"
        for yr, mo in affected_partitions
    ]
    replace_where_clause = " OR ".join(partition_predicates)

    recomputed_kpis_df = spark.sql(f"""
        SELECT
            purchase_year,
            purchase_month,
            customer_state,
            COUNT(order_id) AS total_orders,
            CAST(COALESCE(SUM(expected_total), 0.00) AS DECIMAL(18,2)) AS total_expected_gmv,
            CAST(COALESCE(SUM(paid_total), 0.00) AS DECIMAL(18,2)) AS total_paid_total,
            COUNT(DISTINCT customer_unique_id) AS unique_customers,
            COUNT_IF(reconciliation_status = 'AMOUNT_MISMATCH') AS amount_mismatch_count,
            CAST(
                ROUND(
                    100.0 * COUNT_IF(reconciliation_status = 'AMOUNT_MISMATCH') / NULLIF(COUNT(order_id), 0),
                    2
                ) AS DECIMAL(7,2)
            ) AS mismatch_rate_pct,
            COUNT(is_late_delivery) AS evaluable_delivery_count,
            COUNT_IF(is_late_delivery = TRUE) AS late_delivery_count,
            CAST(
                ROUND(
                    100.0 * COUNT_IF(is_late_delivery = TRUE) / NULLIF(COUNT(is_late_delivery), 0),
                    2
                ) AS DECIMAL(7,2)
            ) AS late_delivery_rate_pct,
            CURRENT_TIMESTAMP() AS updated_at
        FROM {gold_fqn}.fact_order_reconciliation
        WHERE reconciliation_status != 'ORPHAN_PAYMENT'
          AND customer_state IS NOT NULL
          AND ({replace_where_clause})
        GROUP BY purchase_year, purchase_month, customer_state
    """)

    (
        recomputed_kpis_df.write
        .format("delta")
        .mode("overwrite")
        .option("replaceWhere", replace_where_clause)
        .saveAsTable(gold_table_name)
    )
    print(f"Updated {gold_table_name} for {len(affected_partitions)} partition(s).")
else:
    print("No non-orphan KPI partitions affected; skipping KPI overwrite.")

# COMMAND ----------

# 4. Create or refresh Payment-Method Breakdown SQL View from Silver payments
spark.sql(f"""
CREATE OR REPLACE VIEW {gold_fqn}.v_payment_method_breakdown AS
SELECT
    payment_type,
    COUNT(*) AS transaction_count,
    CAST(COALESCE(SUM(payment_value), 0.00) AS DECIMAL(18,2)) AS total_payment_value
FROM {silver_fqn}.payments
GROUP BY payment_type
""")
print(f"Refreshed view: {gold_fqn}.v_payment_method_breakdown")

# COMMAND ----------

# 5. Preview outputs
kpis_preview = spark.sql(f"""
    SELECT *
    FROM {gold_fqn}.agg_state_monthly_kpis
    ORDER BY purchase_year, purchase_month, total_expected_gmv DESC
    LIMIT 20
""")
display(kpis_preview) if "display" in globals() else kpis_preview.show(truncate=False)

pm_preview = spark.sql(f"""
    SELECT *
    FROM {gold_fqn}.v_payment_method_breakdown
    ORDER BY total_payment_value DESC
""")
display(pm_preview) if "display" in globals() else pm_preview.show(truncate=False)
