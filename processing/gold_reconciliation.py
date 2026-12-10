# Databricks notebook source
# MAGIC %md
# MAGIC # Step 2 (Member 4): Incremental Gold Order Reconciliation
# MAGIC
# MAGIC Builds and incrementally updates `gold.fact_order_reconciliation` (1 row per `order_id`, partitioned by
# MAGIC `purchase_year`, `purchase_month`).
# MAGIC
# MAGIC **Key Guarantees:**
# MAGIC 1. Pre-aggregates `silver.order_items` and `silver.payments` by `order_id` *before* joining (prevents Cartesian double-counting).
# MAGIC 2. Reads complete current Silver state for every affected `order_id` and `MERGE`s into Gold (never blindly adds amounts).
# MAGIC 3. Preserves `ORPHAN_PAYMENT` rows in documented unknown partition `(purchase_year=0, purchase_month=0)`.
# MAGIC 4. Enforces strict `reconciliation_status` precedence (zero-value orders stay `UNPAID_PENDING`, not `MATCHED`).
# MAGIC 5. Keeps `is_late_delivery` and `delivery_delay_days` strictly `NULL` when `order_delivered_customer_date` is missing.

# COMMAND ----------

from pyspark.sql import functions as F

dbutils.widgets.text("catalog_name", "", "Catalog Name (blank = auto-detect)")
dbutils.widgets.text("silver_schema", "silver", "Silver Schema")
dbutils.widgets.text("gold_schema", "gold", "Gold Schema")
dbutils.widgets.text("metadata_schema", "metadata", "Metadata Schema")
dbutils.widgets.text("batch_id", "ALL", "Batch ID (e.g., batch_001, batch_002, or ALL)")
dbutils.widgets.dropdown("reconcile_mode", "incremental", ["incremental", "full"], "Reconcile Mode")

requested_catalog = dbutils.widgets.get("catalog_name").strip()
silver_schema = dbutils.widgets.get("silver_schema").strip()
gold_schema = dbutils.widgets.get("gold_schema").strip()
metadata_schema = dbutils.widgets.get("metadata_schema").strip()
batch_id = dbutils.widgets.get("batch_id").strip() or "ALL"
reconcile_mode = dbutils.widgets.get("reconcile_mode").strip().lower()

catalog_name = requested_catalog if requested_catalog else spark.sql("SELECT current_catalog()").collect()[0][0]
silver_fqn = f"`{catalog_name}`.`{silver_schema}`"
gold_fqn = f"`{catalog_name}`.`{gold_schema}`"
meta_fqn = f"`{catalog_name}`.`{metadata_schema}`"

print(f"Running Gold reconciliation | catalog={catalog_name} | batch_id={batch_id} | mode={reconcile_mode}")

# COMMAND ----------

# 1. Ensure Gold schema and partitioned Delta table exist
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {gold_fqn}")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {gold_fqn}.fact_order_reconciliation (
    order_id STRING NOT NULL,
    customer_id STRING,
    customer_unique_id STRING,
    customer_state STRING,
    order_status STRING,
    order_purchase_timestamp TIMESTAMP,
    order_delivered_customer_date TIMESTAMP,
    order_estimated_delivery_date TIMESTAMP,
    expected_total DECIMAL(18,2) NOT NULL,
    paid_total DECIMAL(18,2) NOT NULL,
    reconciliation_status STRING NOT NULL,
    is_late_delivery BOOLEAN,
    delivery_delay_days DECIMAL(10,2),
    last_updated_batch_id STRING,
    reconciled_at TIMESTAMP NOT NULL,
    purchase_year INT NOT NULL,
    purchase_month INT NOT NULL
)
USING DELTA
PARTITIONED BY (purchase_year, purchase_month)
""")

# COMMAND ----------

# 2. Resolve affected order_ids cleanly
# Primary source: metadata.affected_orders for the target batch_id.
# Fallback: union distinct order_ids across Silver tables matching _batch_id (or all rows if batch_id == 'ALL' / full).
def build_affected_orders_df():
    affected_table = f"{meta_fqn}.affected_orders"
    has_metadata = spark.catalog.tableExists(f"{catalog_name}.{metadata_schema}.affected_orders")

    if reconcile_mode == "full" or batch_id.upper() == "ALL":
        return spark.sql(f"""
            SELECT order_id FROM {silver_fqn}.orders
            UNION
            SELECT order_id FROM {silver_fqn}.order_items
            UNION
            SELECT order_id FROM {silver_fqn}.payments
        """).distinct()

    escaped_batch = batch_id.replace("'", "''")
    meta_df = None
    if has_metadata:
        meta_df = spark.sql(f"""
            SELECT DISTINCT order_id
            FROM {affected_table}
            WHERE batch_id = '{escaped_batch}'
              AND order_id IS NOT NULL
        """)

    # Also check Silver _batch_id audit columns so replays without metadata entries still recover safely
    silver_touched_df = spark.sql(f"""
        SELECT order_id FROM {silver_fqn}.orders WHERE _batch_id = '{escaped_batch}'
        UNION
        SELECT order_id FROM {silver_fqn}.order_items WHERE _batch_id = '{escaped_batch}'
        UNION
        SELECT order_id FROM {silver_fqn}.payments WHERE _batch_id = '{escaped_batch}'
        UNION
        SELECT o.order_id
        FROM {silver_fqn}.orders o
        INNER JOIN {silver_fqn}.customers c
            ON o.customer_id = c.customer_id
        WHERE c._batch_id = '{escaped_batch}'
    """).distinct()

    if meta_df is not None:
        return meta_df.union(silver_touched_df).distinct()
    return silver_touched_df


affected_orders_df = build_affected_orders_df()
affected_orders_df.createOrReplaceTempView("tmp_affected_orders")
affected_count = affected_orders_df.count()
print(f"Affected order_ids resolved for reconciliation: {affected_count}")

# COMMAND ----------

# 3. Pre-aggregate current Silver items and payments for affected orders, then compute staged Gold rows
if affected_count > 0:
    escaped_batch = batch_id.replace("'", "''")
    staged_reconciliation_df = spark.sql(f"""
        WITH affected AS (
            SELECT DISTINCT order_id FROM tmp_affected_orders
        ),
        orders_scoped AS (
            SELECT
                o.order_id,
                o.customer_id,
                o.order_status,
                o.order_purchase_timestamp,
                o.order_delivered_customer_date,
                o.order_estimated_delivery_date,
                o.purchase_year,
                o.purchase_month
            FROM {silver_fqn}.orders o
            INNER JOIN affected a
                ON o.order_id = a.order_id
        ),
        items_agg AS (
            SELECT
                i.order_id,
                CAST(COALESCE(SUM(i.price + i.freight_value), 0.00) AS DECIMAL(18,2)) AS expected_total
            FROM {silver_fqn}.order_items i
            INNER JOIN affected a
                ON i.order_id = a.order_id
            GROUP BY i.order_id
        ),
        payments_agg AS (
            SELECT
                p.order_id,
                CAST(COALESCE(SUM(p.payment_value), 0.00) AS DECIMAL(18,2)) AS paid_total
            FROM {silver_fqn}.payments p
            INNER JOIN affected a
                ON p.order_id = a.order_id
            GROUP BY p.order_id
        ),
        joined AS (
            SELECT
                a.order_id,
                o.customer_id,
                c.customer_unique_id,
                c.customer_state,
                o.order_status,
                o.order_purchase_timestamp,
                o.order_delivered_customer_date,
                o.order_estimated_delivery_date,
                CAST(COALESCE(i.expected_total, 0.00) AS DECIMAL(18,2)) AS expected_total,
                CAST(COALESCE(p.paid_total, 0.00) AS DECIMAL(18,2)) AS paid_total,
                CASE
                    WHEN o.order_id IS NULL AND COALESCE(p.paid_total, CAST(0.00 AS DECIMAL(18,2))) > CAST(0.00 AS DECIMAL(18,2))
                        THEN 'ORPHAN_PAYMENT'
                    WHEN o.order_id IS NOT NULL AND COALESCE(p.paid_total, CAST(0.00 AS DECIMAL(18,2))) = CAST(0.00 AS DECIMAL(18,2))
                        THEN 'UNPAID_PENDING'
                    WHEN o.order_id IS NOT NULL
                         AND ABS(
                             COALESCE(i.expected_total, CAST(0.00 AS DECIMAL(18,2)))
                             - COALESCE(p.paid_total, CAST(0.00 AS DECIMAL(18,2)))
                         ) <= CAST(0.01 AS DECIMAL(18,2))
                        THEN 'MATCHED'
                    ELSE 'AMOUNT_MISMATCH'
                END AS reconciliation_status,
                CASE
                    WHEN o.order_delivered_customer_date IS NULL OR o.order_estimated_delivery_date IS NULL THEN NULL
                    ELSE (o.order_delivered_customer_date > o.order_estimated_delivery_date)
                END AS is_late_delivery,
                CASE
                    WHEN o.order_delivered_customer_date IS NULL OR o.order_estimated_delivery_date IS NULL THEN NULL
                    ELSE CAST(
                        TIMESTAMPDIFF(SECOND, o.order_estimated_delivery_date, o.order_delivered_customer_date) / 86400.0
                        AS DECIMAL(10,2)
                    )
                END AS delivery_delay_days,
                '{escaped_batch}' AS last_updated_batch_id,
                CURRENT_TIMESTAMP() AS reconciled_at,
                COALESCE(o.purchase_year, 0) AS purchase_year,
                COALESCE(o.purchase_month, 0) AS purchase_month
            FROM affected a
            LEFT JOIN orders_scoped o
                ON a.order_id = o.order_id
            LEFT JOIN {silver_fqn}.customers c
                ON o.customer_id = c.customer_id
            LEFT JOIN items_agg i
                ON a.order_id = i.order_id
            LEFT JOIN payments_agg p
                ON a.order_id = p.order_id
            WHERE o.order_id IS NOT NULL
               OR COALESCE(p.paid_total, CAST(0.00 AS DECIMAL(18,2))) > CAST(0.00 AS DECIMAL(18,2))
        )
        SELECT * FROM joined
    """)

    staged_reconciliation_df.createOrReplaceTempView("tmp_staged_reconciliation")

    # 4. Idempotent Delta MERGE keyed strictly on order_id (1 row per order_id)
    # Matching on order_id alone also ensures an orphan payment (partition 0/0) moves cleanly
    # to its real purchase_year/purchase_month partition if its order arrives in a later batch.
    spark.sql(f"""
        MERGE INTO {gold_fqn}.fact_order_reconciliation AS target
        USING tmp_staged_reconciliation AS source
        ON target.order_id = source.order_id
        WHEN MATCHED THEN UPDATE SET
            target.customer_id                   = source.customer_id,
            target.customer_unique_id            = source.customer_unique_id,
            target.customer_state                = source.customer_state,
            target.order_status                  = source.order_status,
            target.order_purchase_timestamp      = source.order_purchase_timestamp,
            target.order_delivered_customer_date = source.order_delivered_customer_date,
            target.order_estimated_delivery_date = source.order_estimated_delivery_date,
            target.expected_total                = source.expected_total,
            target.paid_total                    = source.paid_total,
            target.reconciliation_status         = source.reconciliation_status,
            target.is_late_delivery              = source.is_late_delivery,
            target.delivery_delay_days           = source.delivery_delay_days,
            target.last_updated_batch_id         = source.last_updated_batch_id,
            target.reconciled_at                 = source.reconciled_at,
            target.purchase_year                 = source.purchase_year,
            target.purchase_month                = source.purchase_month
        WHEN NOT MATCHED THEN INSERT (
            order_id,
            customer_id,
            customer_unique_id,
            customer_state,
            order_status,
            order_purchase_timestamp,
            order_delivered_customer_date,
            order_estimated_delivery_date,
            expected_total,
            paid_total,
            reconciliation_status,
            is_late_delivery,
            delivery_delay_days,
            last_updated_batch_id,
            reconciled_at,
            purchase_year,
            purchase_month
        ) VALUES (
            source.order_id,
            source.customer_id,
            source.customer_unique_id,
            source.customer_state,
            source.order_status,
            source.order_purchase_timestamp,
            source.order_delivered_customer_date,
            source.order_estimated_delivery_date,
            source.expected_total,
            source.paid_total,
            source.reconciliation_status,
            source.is_late_delivery,
            source.delivery_delay_days,
            source.last_updated_batch_id,
            source.reconciled_at,
            source.purchase_year,
            source.purchase_month
        )
    """)
else:
    print("No affected order_ids found; skipping Gold MERGE.")

# COMMAND ----------

# 5. Quick summary check
summary_df = spark.sql(f"""
    SELECT
        reconciliation_status,
        COUNT(*) AS order_count,
        CAST(SUM(expected_total) AS DECIMAL(18,2)) AS total_expected,
        CAST(SUM(paid_total) AS DECIMAL(18,2)) AS total_paid
    FROM {gold_fqn}.fact_order_reconciliation
    GROUP BY reconciliation_status
    ORDER BY reconciliation_status
""")
display(summary_df) if "display" in globals() else summary_df.show(truncate=False)
