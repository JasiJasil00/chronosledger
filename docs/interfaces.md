# ChronosLedger — Shared Data & Interface Contracts

This document locks the schemas, naming, partition conventions, and handoff metadata between **Member 1 (Infra)**, **Member 2 (Ingestion/Orchestration)**, **Member 3 (Bronze-to-Silver)**, and **Member 4 (Gold & SQL Analytics)**.

---

## 1. Shared Environment Configuration Keys

All modules read non-secret environment coordinates via Databricks widgets / environment variables (never hardcoded secrets):

- `AZURE_RESOURCE_GROUP`
- `AZURE_STORAGE_ACCOUNT`
- `AZURE_STORAGE_CONTAINER`
- `AZURE_SERVICE_BUS_NAMESPACE`
- `AZURE_SERVICE_BUS_QUEUE`
- `DATABRICKS_HOST`
- `DATABRICKS_JOB_ID`
- `DATABRICKS_CATALOG` (e.g., `chronosledger` if Unity Catalog is enabled, or `hive_metastore` fallback)
- `DATABRICKS_SILVER_SCHEMA` (default: `silver`)
- `DATABRICKS_GOLD_SCHEMA` (default: `gold`)
- `DATABRICKS_METADATA_SCHEMA` (default: `metadata`)

---

## 2. ADLS Gen2 Layout

```text
abfss://<container>@<storage_account>.dfs.core.windows.net/
├── bronze/
│   ├── batch_001/
│   │   ├── orders.csv
│   │   ├── order_items.csv
│   │   ├── customers.csv
│   │   ├── payments.csv
│   │   └── manifest.json
│   └── batch_002/
│       ├── orders.csv
│       ├── order_items.csv
│       ├── customers.csv
│       ├── payments.csv
│       └── manifest.json
├── quarantine/
│   ├── orders/
│   ├── order_items/
│   ├── payments/
│   └── customers/
├── silver/
│   ├── orders/
│   ├── order_items/
│   ├── payments/
│   └── customers/
├── gold/
│   ├── fact_order_reconciliation/
│   └── agg_state_monthly_kpis/
└── metadata/
    ├── batch_processing_status/
    ├── affected_orders/
    └── processing_metrics/
```

---

## 3. Silver Layer Schemas (Member 3 Output $\rightarrow$ Member 4 Input)

All Silver tables are **Delta Lake** tables partitioned by `(purchase_year, purchase_month)`.

> **Orphan / Unmatched Partition Rule:** Do not fabricate timestamps for orphan payments or unmatched child rows. Where `order_purchase_timestamp` cannot be resolved from `silver.orders`, set `purchase_year = 0` and `purchase_month = 0` (the documented unknown partition).

### 3.1 `silver.orders`
- **Natural Key:** `order_id`
- **Partition Columns:** `purchase_year`, `purchase_month`

| Column | Type | Nullable | Notes |
|---|---|---|---|
| `order_id` | `STRING` | NO | Primary / natural key |
| `customer_id` | `STRING` | NO | Per-order FK to `silver.customers` |
| `order_status` | `STRING` | YES | e.g., `delivered`, `shipped`, `canceled` |
| `order_purchase_timestamp` | `TIMESTAMP` | NO | Drives partitioning |
| `order_approved_at` | `TIMESTAMP` | YES | |
| `order_delivered_customer_date` | `TIMESTAMP` | YES | Legitimate NULL when undelivered |
| `order_estimated_delivery_date` | `TIMESTAMP` | YES | SLA threshold timestamp |
| `_batch_id` | `STRING` | YES | Audit metadata |
| `_source_file` | `STRING` | YES | Audit metadata |
| `_ingested_at` | `TIMESTAMP` | YES | Audit metadata |
| `purchase_year` | `INT` | NO | `YEAR(order_purchase_timestamp)` |
| `purchase_month` | `INT` | NO | `MONTH(order_purchase_timestamp)` |

### 3.2 `silver.order_items`
- **Natural Key:** `(order_id, order_item_id)`
- **Partition Columns:** `purchase_year`, `purchase_month`

| Column | Type | Nullable | Notes |
|---|---|---|---|
| `order_id` | `STRING` | NO | FK to `silver.orders` |
| `order_item_id` | `INT` | NO | Line sequence within order |
| `product_id` | `STRING` | YES | |
| `seller_id` | `STRING` | YES | |
| `price` | `DECIMAL(18,2)` | NO | Must be `>= 0` |
| `freight_value` | `DECIMAL(18,2)` | NO | Must be `>= 0` |
| `_batch_id` | `STRING` | YES | |
| `_source_file` | `STRING` | YES | |
| `_ingested_at` | `TIMESTAMP` | YES | |
| `purchase_year` | `INT` | NO | Derived from `silver.orders` (`0` if unmatched) |
| `purchase_month` | `INT` | NO | Derived from `silver.orders` (`0` if unmatched) |

### 3.3 `silver.payments`
- **Natural Key:** `(order_id, payment_sequential)`
- **Partition Columns:** `purchase_year`, `purchase_month`

| Column | Type | Nullable | Notes |
|---|---|---|---|
| `order_id` | `STRING` | NO | Includes synthetic orphan payment `order_id`s |
| `payment_sequential` | `INT` | NO | Payment sequence number |
| `payment_type` | `STRING` | NO | e.g., `credit_card`, `boleto`, `voucher`, `debit_card` |
| `payment_installments` | `INT` | YES | |
| `payment_value` | `DECIMAL(18,2)` | NO | Must be `> 0` |
| `_batch_id` | `STRING` | YES | |
| `_source_file` | `STRING` | YES | |
| `_ingested_at` | `TIMESTAMP` | YES | |
| `purchase_year` | `INT` | NO | Derived from `silver.orders` (`0` for orphan payments) |
| `purchase_month` | `INT` | NO | Derived from `silver.orders` (`0` for orphan payments) |

### 3.4 `silver.customers`
- **Natural Key:** `customer_id`
- **Partition Columns:** `purchase_year`, `purchase_month`

| Column | Type | Nullable | Notes |
|---|---|---|---|
| `customer_id` | `STRING` | NO | Per-order customer key |
| `customer_unique_id` | `STRING` | NO | Persistent buyer ID across repeat purchases |
| `customer_city` | `STRING` | YES | |
| `customer_state` | `STRING` | NO | 2-letter Brazilian state code |
| `_batch_id` | `STRING` | YES | |
| `_source_file` | `STRING` | YES | |
| `_ingested_at` | `TIMESTAMP` | YES | |
| `purchase_year` | `INT` | NO | Derived from `silver.orders` (`0` if unmatched) |
| `purchase_month` | `INT` | NO | Derived from `silver.orders` (`0` if unmatched) |

### 3.5 `metadata.affected_orders`
Written by Member 3 on every Silver merge (including replays/recoveries so Gold can always reconcile idempotently):

| Column | Type | Nullable | Notes |
|---|---|---|---|
| `batch_id` | `STRING` | NO | e.g., `batch_001`, `batch_002` |
| `order_id` | `STRING` | NO | Affected `order_id` (including orphan payment IDs) |
| `source_table` | `STRING` | NO | `orders` / `order_items` / `payments` / `customers` |
| `source_file` | `STRING` | YES | Bronze file path |
| `recorded_at` | `TIMESTAMP` | NO | |

---

## 4. Gold Layer Schemas (Owned by Member 4)

### 4.1 `gold.fact_order_reconciliation`
- **Grain:** Strictly 1 row per `order_id` (including orphan payment `order_id`s).
- **Partition Columns:** `purchase_year`, `purchase_month` (`0`, `0` for `ORPHAN_PAYMENT`).

| Column | Type | Nullable | Rule / Definition |
|---|---|---|---|
| `order_id` | `STRING` | NO | Merge key |
| `customer_id` | `STRING` | YES | NULL for `ORPHAN_PAYMENT` |
| `customer_unique_id` | `STRING` | YES | NULL for `ORPHAN_PAYMENT` |
| `customer_state` | `STRING` | YES | NULL for `ORPHAN_PAYMENT` |
| `order_status` | `STRING` | YES | NULL for `ORPHAN_PAYMENT` |
| `order_purchase_timestamp` | `TIMESTAMP` | YES | NULL for `ORPHAN_PAYMENT` |
| `order_delivered_customer_date` | `TIMESTAMP` | YES | NULL if not delivered |
| `order_estimated_delivery_date` | `TIMESTAMP` | YES | |
| `expected_total` | `DECIMAL(18,2)` | NO | Pre-aggregated `SUM(price + freight_value)`, default `0.00` |
| `paid_total` | `DECIMAL(18,2)` | NO | Pre-aggregated `SUM(payment_value)`, default `0.00` |
| `reconciliation_status` | `STRING` | NO | See exact precedence below |
| `is_late_delivery` | `BOOLEAN` | YES | `order_delivered_customer_date > order_estimated_delivery_date`; NULL if delivered date is NULL |
| `delivery_delay_days` | `DECIMAL(10,2)` | YES | `CAST(TIMESTAMPDIFF(SECOND, order_estimated_delivery_date, order_delivered_customer_date) / 86400.0 AS DECIMAL(10,2))`; signed (early = negative, late = positive); NULL if delivered date is NULL |
| `last_updated_batch_id` | `STRING` | YES | |
| `reconciled_at` | `TIMESTAMP` | NO | |
| `purchase_year` | `INT` | NO | `0` when `order_purchase_timestamp` is NULL |
| `purchase_month` | `INT` | NO | `0` when `order_purchase_timestamp` is NULL |

#### Reconciliation Status Precedence (Strict Evaluation Order)
1. **`ORPHAN_PAYMENT`**: `order` does not exist in `silver.orders` AND `paid_total > 0`
2. **`UNPAID_PENDING`**: `order` exists in `silver.orders` AND `paid_total = 0.00` *(evaluated before `MATCHED` so zero-item unpaid orders stay `UNPAID_PENDING`)*
3. **`MATCHED`**: `order` exists AND `paid_total > 0.00` AND `ABS(expected_total - paid_total) <= 0.01`
4. **`AMOUNT_MISMATCH`**: `order` exists AND `paid_total > 0.00` AND `ABS(expected_total - paid_total) > 0.01`

### 4.2 `gold.agg_state_monthly_kpis`
- **Grain:** 1 row per `(purchase_year, purchase_month, customer_state)`
- **Partition Columns:** `purchase_year`, `purchase_month`
- **Scope:** Excludes `ORPHAN_PAYMENT` rows (`customer_state IS NOT NULL` / actual orders).

| Column | Type | Nullable | Definition |
|---|---|---|---|
| `purchase_year` | `INT` | NO | |
| `purchase_month` | `INT` | NO | |
| `customer_state` | `STRING` | NO | |
| `total_orders` | `BIGINT` | NO | `COUNT(order_id)` |
| `total_expected_gmv` | `DECIMAL(18,2)` | NO | `SUM(expected_total)` |
| `total_paid_total` | `DECIMAL(18,2)` | NO | `SUM(paid_total)` |
| `unique_customers` | `BIGINT` | NO | `COUNT(DISTINCT customer_unique_id)` |
| `amount_mismatch_count` | `BIGINT` | NO | `COUNT_IF(reconciliation_status = 'AMOUNT_MISMATCH')` |
| `mismatch_rate_pct` | `DECIMAL(7,2)` | NO | `ROUND(100.0 * amount_mismatch_count / NULLIF(total_orders, 0), 2)` |
| `evaluable_delivery_count` | `BIGINT` | NO | `COUNT(is_late_delivery)` |
| `late_delivery_count` | `BIGINT` | NO | `COUNT_IF(is_late_delivery = TRUE)` |
| `late_delivery_rate_pct` | `DECIMAL(7,2)` | YES | `ROUND(100.0 * late_delivery_count / NULLIF(evaluable_delivery_count, 0), 2)` |
| `updated_at` | `TIMESTAMP` | NO | |

### 4.3 `gold.v_payment_method_breakdown` (View)
Reads directly from `silver.payments`:
- `payment_type` (`STRING`)
- `transaction_count` (`BIGINT`)
- `total_payment_value` (`DECIMAL(18,2)`)
