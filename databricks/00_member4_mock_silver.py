# Databricks notebook source
# MAGIC %md
# MAGIC # Step 1 (Member 4): Environment Verification & Mock Silver Setup
# MAGIC
# MAGIC **Purpose:**
# MAGIC 1. Verify Databricks runtime, active catalog (`Unity Catalog` vs `hive_metastore`), and Delta Lake support.
# MAGIC 2. Create `silver`, `gold`, and `metadata` schemas safely.
# MAGIC 3. Populate deterministic **Batch 1 mock Silver Delta tables** covering every Gold reconciliation edge case
# MAGIC    so Member 4 can build and test Gold logic immediately without blocking on Members 1–3.

# COMMAND ----------

# Widget parameters so catalog/schema names are never hardcoded
dbutils.widgets.text("catalog_name", "", "Catalog Name (leave blank to auto-detect)")
dbutils.widgets.text("silver_schema", "silver", "Silver Schema")
dbutils.widgets.text("gold_schema", "gold", "Gold Schema")
dbutils.widgets.text("metadata_schema", "metadata", "Metadata Schema")

requested_catalog = dbutils.widgets.get("catalog_name").strip()
silver_schema = dbutils.widgets.get("silver_schema").strip()
gold_schema = dbutils.widgets.get("gold_schema").strip()
metadata_schema = dbutils.widgets.get("metadata_schema").strip()

# COMMAND ----------

# 1. Inspect environment & auto-detect active catalog
spark_version = spark.version
current_user = spark.sql("SELECT current_user()").collect()[0][0]
detected_catalog = spark.sql("SELECT current_catalog()").collect()[0][0]
catalog_name = requested_catalog if requested_catalog else detected_catalog

print(f"Spark Version   : {spark_version}")
print(f"Current User    : {current_user}")
print(f"Active Catalog  : {catalog_name}")

spark.sql(f"USE CATALOG `{catalog_name}`")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog_name}`.`{silver_schema}`")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog_name}`.`{gold_schema}`")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog_name}`.`{metadata_schema}`")

print(f"Verified schemas: {catalog_name}.{silver_schema}, {catalog_name}.{gold_schema}, {catalog_name}.{metadata_schema}")

# COMMAND ----------

# 2. Build deterministic Mock Silver Delta tables (Batch 1 state)
# Edge cases included in Batch 1:
# - ORD_MATCH_001   : 2 items + 2 payments (tests pre-aggregation / anti-Cartesian + MATCHED + late delivery)
# - ORD_PENDING_002 : 1 item  + 0 payments (tests UNPAID_PENDING + NULL delivery SLA fields)
# - ORD_MISMATCH_003: 1 item (100.00) + 1 payment (80.00) (tests AMOUNT_MISMATCH + early/on-time delivery)
# - ORD_ZERO_004    : 0 items (0.00) + 0 payments (0.00) (tests zero-value precedence -> UNPAID_PENDING)
# - ORD_REPEAT_005  : Repeat human buyer (same customer_unique_id as ORD_MATCH_001, different customer_id)

spark.sql(f"""
CREATE OR REPLACE TABLE `{catalog_name}`.`{silver_schema}`.orders
USING DELTA
PARTITIONED BY (purchase_year, purchase_month)
AS
SELECT
    order_id,
    customer_id,
    order_status,
    CAST(order_purchase_timestamp AS TIMESTAMP) AS order_purchase_timestamp,
    CAST(order_approved_at AS TIMESTAMP) AS order_approved_at,
    CAST(order_delivered_customer_date AS TIMESTAMP) AS order_delivered_customer_date,
    CAST(order_estimated_delivery_date AS TIMESTAMP) AS order_estimated_delivery_date,
    _batch_id,
    _source_file,
    CURRENT_TIMESTAMP() AS _ingested_at,
    YEAR(CAST(order_purchase_timestamp AS TIMESTAMP)) AS purchase_year,
    MONTH(CAST(order_purchase_timestamp AS TIMESTAMP)) AS purchase_month
FROM VALUES
    ('ORD_MATCH_001',    'CUST_001', 'delivered', '2018-01-05 10:00:00', '2018-01-05 10:15:00', '2018-01-18 14:30:00', '2018-01-15 00:00:00', 'batch_001', 'bronze/batch_001/orders.csv'),
    ('ORD_PENDING_002',  'CUST_002', 'shipped',   '2018-01-12 09:30:00', NULL,                  NULL,                  '2018-01-25 00:00:00', 'batch_001', 'bronze/batch_001/orders.csv'),
    ('ORD_MISMATCH_003', 'CUST_003', 'delivered', '2018-01-20 16:00:00', '2018-01-20 16:05:00', '2018-01-24 12:00:00', '2018-01-28 00:00:00', 'batch_001', 'bronze/batch_001/orders.csv'),
    ('ORD_ZERO_004',     'CUST_004', 'created',   '2018-02-02 11:00:00', NULL,                  NULL,                  '2018-02-15 00:00:00', 'batch_001', 'bronze/batch_001/orders.csv'),
    ('ORD_REPEAT_005',   'CUST_005', 'delivered', '2018-01-25 18:00:00', '2018-01-25 18:10:00', '2018-02-05 10:00:00', '2018-02-02 00:00:00', 'batch_001', 'bronze/batch_001/orders.csv')
AS t(
    order_id, customer_id, order_status,
    order_purchase_timestamp, order_approved_at,
    order_delivered_customer_date, order_estimated_delivery_date,
    _batch_id, _source_file
)
""")

spark.sql(f"""
CREATE OR REPLACE TABLE `{catalog_name}`.`{silver_schema}`.order_items
USING DELTA
PARTITIONED BY (purchase_year, purchase_month)
AS
SELECT
    order_id,
    CAST(order_item_id AS INT) AS order_item_id,
    product_id,
    seller_id,
    CAST(price AS DECIMAL(18,2)) AS price,
    CAST(freight_value AS DECIMAL(18,2)) AS freight_value,
    _batch_id,
    _source_file,
    CURRENT_TIMESTAMP() AS _ingested_at,
    CAST(purchase_year AS INT) AS purchase_year,
    CAST(purchase_month AS INT) AS purchase_month
FROM VALUES
    ('ORD_MATCH_001',    1, 'PROD_A', 'SELL_1', 100.00, 15.00, 'batch_001', 'bronze/batch_001/order_items.csv', 2018, 1),
    ('ORD_MATCH_001',    2, 'PROD_B', 'SELL_2',  50.00, 10.00, 'batch_001', 'bronze/batch_001/order_items.csv', 2018, 1),
    ('ORD_PENDING_002',  1, 'PROD_C', 'SELL_1', 200.00, 20.00, 'batch_001', 'bronze/batch_001/order_items.csv', 2018, 1),
    ('ORD_MISMATCH_003', 1, 'PROD_D', 'SELL_3',  90.00, 10.00, 'batch_001', 'bronze/batch_001/order_items.csv', 2018, 1),
    ('ORD_REPEAT_005',   1, 'PROD_E', 'SELL_2',  75.00, 10.00, 'batch_001', 'bronze/batch_001/order_items.csv', 2018, 1)
AS t(
    order_id, order_item_id, product_id, seller_id,
    price, freight_value, _batch_id, _source_file,
    purchase_year, purchase_month
)
""")

spark.sql(f"""
CREATE OR REPLACE TABLE `{catalog_name}`.`{silver_schema}`.payments
USING DELTA
PARTITIONED BY (purchase_year, purchase_month)
AS
SELECT
    order_id,
    CAST(payment_sequential AS INT) AS payment_sequential,
    payment_type,
    CAST(payment_installments AS INT) AS payment_installments,
    CAST(payment_value AS DECIMAL(18,2)) AS payment_value,
    _batch_id,
    _source_file,
    CURRENT_TIMESTAMP() AS _ingested_at,
    CAST(purchase_year AS INT) AS purchase_year,
    CAST(purchase_month AS INT) AS purchase_month
FROM VALUES
    ('ORD_MATCH_001',    1, 'voucher',     1,  50.00, 'batch_001', 'bronze/batch_001/payments.csv', 2018, 1),
    ('ORD_MATCH_001',    2, 'credit_card', 2, 125.00, 'batch_001', 'bronze/batch_001/payments.csv', 2018, 1),
    ('ORD_MISMATCH_003', 1, 'boleto',      1,  80.00, 'batch_001', 'bronze/batch_001/payments.csv', 2018, 1),
    ('ORD_REPEAT_005',   1, 'credit_card', 1,  85.00, 'batch_001', 'bronze/batch_001/payments.csv', 2018, 1)
AS t(
    order_id, payment_sequential, payment_type,
    payment_installments, payment_value,
    _batch_id, _source_file, purchase_year, purchase_month
)
""")

spark.sql(f"""
CREATE OR REPLACE TABLE `{catalog_name}`.`{silver_schema}`.customers
USING DELTA
PARTITIONED BY (purchase_year, purchase_month)
AS
SELECT
    customer_id,
    customer_unique_id,
    customer_city,
    customer_state,
    _batch_id,
    _source_file,
    CURRENT_TIMESTAMP() AS _ingested_at,
    CAST(purchase_year AS INT) AS purchase_year,
    CAST(purchase_month AS INT) AS purchase_month
FROM VALUES
    ('CUST_001', 'HUMAN_A', 'sao paulo',      'SP', 'batch_001', 'bronze/batch_001/customers.csv', 2018, 1),
    ('CUST_002', 'HUMAN_B', 'sao paulo',      'SP', 'batch_001', 'bronze/batch_001/customers.csv', 2018, 1),
    ('CUST_003', 'HUMAN_C', 'rio de janeiro', 'RJ', 'batch_001', 'bronze/batch_001/customers.csv', 2018, 1),
    ('CUST_004', 'HUMAN_D', 'belo horizonte', 'MG', 'batch_001', 'bronze/batch_001/customers.csv', 2018, 2),
    ('CUST_005', 'HUMAN_A', 'sao paulo',      'SP', 'batch_001', 'bronze/batch_001/customers.csv', 2018, 1)
AS t(
    customer_id, customer_unique_id, customer_city, customer_state,
    _batch_id, _source_file, purchase_year, purchase_month
)
""")

spark.sql(f"""
CREATE OR REPLACE TABLE `{catalog_name}`.`{metadata_schema}`.affected_orders
USING DELTA
AS
SELECT
    batch_id,
    order_id,
    source_table,
    source_file,
    CURRENT_TIMESTAMP() AS recorded_at
FROM VALUES
    ('batch_001', 'ORD_MATCH_001',    'orders', 'bronze/batch_001/orders.csv'),
    ('batch_001', 'ORD_PENDING_002',  'orders', 'bronze/batch_001/orders.csv'),
    ('batch_001', 'ORD_MISMATCH_003', 'orders', 'bronze/batch_001/orders.csv'),
    ('batch_001', 'ORD_ZERO_004',     'orders', 'bronze/batch_001/orders.csv'),
    ('batch_001', 'ORD_REPEAT_005',   'orders', 'bronze/batch_001/orders.csv')
AS t(batch_id, order_id, source_table, source_file)
""")

# COMMAND ----------

# 3. Verify mock Silver counts
for tbl in [f"{silver_schema}.orders", f"{silver_schema}.order_items", f"{silver_schema}.payments", f"{silver_schema}.customers", f"{metadata_schema}.affected_orders"]:
    cnt = spark.sql(f"SELECT COUNT(*) AS cnt FROM `{catalog_name}`.{tbl}").collect()[0]["cnt"]
    print(f"{catalog_name}.{tbl}: {cnt} rows")
