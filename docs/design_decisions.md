# ChronosLedger — Architectural Design Decisions & Production Roadmap

This document prepares the team to explain and defend every major architectural choice before the evaluation panel, covering both **simple intuitive explanations** and **deep technical justifications** across the five evaluation questions:

1. **What problem does this decision solve?**
2. **Why did we choose this approach?**
3. **What alternative approaches exist?**
4. **What are the limitations of our approach?**
5. **How would we improve it in a production environment?**

---

## 1. Core Platform & Pipeline Design Decisions (Section 11)

### 1.1 ADLS Gen2 (Cloud Object Storage with Hierarchical Namespace)
- **Simple explanation:** A single low-cost cloud hard drive organized like real folders (`bronze/`, `silver/`, `gold/`, `quarantine/`) that every service can read cleanly.
- **1. Problem solved:** Traditional databases struggle to store raw CSVs, audit logs, and large analytical tables cheaply together.
- **2. Why chosen:** ADLS Gen2 separates storage from compute, supports atomic directory renames/moves via Hierarchical Namespace (`abfss://`), and natively backs Delta Lake at low cost.
- **3. Alternatives:** Azure SQL Database / Azure PostgreSQL (expensive at scale, poor fit for raw CSV landing), standard Blob Storage without HNS (slower metadata operations).
- **4. Limitations:** Not designed for sub-10ms OLTP row lookups; requires careful file sizing to avoid the "small files problem."
- **5. Production improvement:** Enable soft-delete, immutable storage policies for financial audit compliance, and Private Endpoints.

### 1.2 Medallion Architecture (`bronze/` $\rightarrow$ `silver/` $\rightarrow$ `gold/` + `quarantine/`)
- **Simple explanation:** Raw dropbox (`bronze`), cleaned & deduplicated pantry (`silver`), rejected broken items (`quarantine`), and ready-to-serve business reports (`gold`).
- **1. Problem solved:** Mixing raw messy CSVs with business KPIs makes debugging and reprocessing impossible when upstream bugs occur.
- **2. Why chosen:** Isolates bad data safely, preserves immutable raw history for replay, and keeps business logic decoupled from ingestion parsing.
- **3. Alternatives:** Single-stage ETL straight from CSV into final SQL tables (hard to debug, loses raw history).
- **4. Limitations:** Stores multiple physical copies across layers, slightly increasing storage footprint and end-to-end latency.
- **5. Production improvement:** Automate Silver/Gold retention pruning and maintain formal data contracts + catalog lineage across layers.

### 1.3 Azure Event Grid (Automatic Event Detection)
- **Simple explanation:** A doorbell that rings automatically the instant a new CSV file lands in `bronze/`.
- **1. Problem solved:** Avoids polling storage on a timer (wasteful) or manually triggering jobs (error-prone).
- **2. Why chosen:** Native `Microsoft.Storage.BlobCreated` event delivery reacts in near real time with zero polling compute.
- **3. Alternatives:** Time-based Databricks scheduled polling (`Auto Loader` file notification/directory listing on cron).
- **4. Limitations:** Event Grid delivers *at-least-once* events (can occasionally send duplicates) and has no long-term message buffering queue semantics by itself.
- **5. Production improvement:** Pair Event Grid directly with Databricks Auto Loader file notification mode for large multi-million-file streams.

### 1.4 Azure Service Bus Queue + Dead-Letter Queue (DLQ)
- **Simple explanation:** A safe waiting room for file alerts with a side bin (DLQ) for corrupt messages that won't process.
- **1. Problem solved:** Bursts of file uploads can overwhelm compute, and one corrupt file could crash or block an unbuffered pipeline.
- **2. Why chosen:** Provides durable buffering, automatic retry counts (`maxDeliveryCount`), and built-in DLQ isolation for poison messages.
- **3. Alternatives:** Azure Storage Queue (simpler, lacks advanced lock/session features), Event Hubs / Kafka (better for high-throughput row streaming, heavier for batch-file notifications).
- **4. Limitations:** Default lock durations require care when downstream jobs run longer than the lock window.
- **5. Production improvement:** Configure explicit Azure Monitor alerts on DLQ depth `> 0` and automated replay/triage tooling.

### 1.5 Azure Functions (Lightweight Orchestration Layer)
- **Simple explanation:** A small traffic cop that reads the queue message, checks if it makes sense, and tells Databricks what to run.
- **1. Problem solved:** Decouples event validation and batch coordination from heavy Spark compute, preventing Databricks clusters from spinning up for malformed events.
- **2. Why chosen:** Serverless pay-per-execution glue that validates `BlobCreated` payloads, extracts `batch_id`/`table_name`, and triggers Databricks Jobs via REST API.
- **3. Alternatives:** Azure Data Factory / Synapse Pipelines (visual orchestration, slower IaC setup in 4 hours), triggering Databricks directly without validation.
- **4. Limitations:** Consumption plan functions have execution time caps (5–10 min), making synchronous long polling risky if Databricks clusters cold-start slowly.
- **5. Production improvement:** Use **Azure Durable Functions** or **Azure Data Factory** with asynchronous callback/webhook completion tracking.

### 1.6 Azure Databricks (Managed Distributed Compute)
- **Simple explanation:** A managed Spark cluster engine built to clean, merge, and aggregate large datasets reliably.
- **1. Problem solved:** Azure Functions cannot cleanly process 100k+ row joins, Delta Lake ACID merges, and partitioned parquet writes within memory/timeout limits.
- **2. Why chosen:** Native PySpark, Spark SQL, Delta Lake, and Databricks SQL Warehouse in one unified platform with built-in query profiles.
- **3. Alternatives:** Azure Synapse Spark + Serverless SQL, Microsoft Fabric, standalone Spark/Trino on AKS (much higher setup overhead).
- **4. Limitations:** Cluster spin-up adds 2–5 minutes of cold-start latency unless Serverless compute or warm pools are used.
- **5. Production improvement:** Enable Photon + Serverless Workflows + Spot/auto-termination policies with job-cluster right-sizing.

### 1.7 Delta Lake (ACID Columnar Storage Format)
- **Simple explanation:** Parquet files upgraded with a transaction log so updates (`MERGE`) never leave half-written broken tables.
- **1. Problem solved:** Plain Parquet files are immutable; updating `UNPAID_PENDING` orders or deduplicating replays safely in plain Parquet risks corruption on concurrent/failed writes.
- **2. Why chosen:** Supports ACID transactions, `MERGE INTO`, `replaceWhere` atomic partition overwrites, and time travel (`DESCRIBE HISTORY`).
- **3. Alternatives:** Apache Iceberg (strong open alternative, slightly more catalog wiring on Azure), plain Parquet (no row-level ACID `MERGE`).
- **4. Limitations:** Frequent incremental merges create small Parquet files over time without compaction.
- **5. Production improvement:** Schedule periodic `OPTIMIZE` + `ZORDER BY (order_id)` (or Liquid Clustering) and `VACUUM` retention jobs.

### 1.8 Natural Keys for Deduplication
- **Simple explanation:** Identifying real business records by their unique IDs (`order_id`, `(order_id, order_item_id)`, `(order_id, payment_sequential)`, `customer_id`) so retries don't create clones.
- **1. Problem solved:** Network retries and Batch 2 replays resend identical records; without key-based deduplication, counts and revenue inflate.
- **2. Why chosen:** Directly matches the Olist domain uniqueness rules required by the specification.
- **3. Alternatives:** File-hash-only deduplication (blocks identical re-uploads, *fails* to catch partial row replays inside new files!).
- **4. Limitations:** Requires choosing a deterministic tie-breaker policy if two rows share a natural key with modified non-key attributes.
- **5. Production improvement:** Add monotonic source sequence numbers / CDC `updated_at` timestamps so `MERGE` always keeps the newest state deterministically.

### 1.9 Incremental Reconciliation (Targeted `MERGE` vs. Full Rebuild)
- **Simple explanation:** Updating only the orders touched by the latest batch instead of throwing away and rebuilding all 100,000 rows every time.
- **1. Problem solved:** Full-table recomputation scales poorly as historical order volume grows to millions/billions of rows.
- **2. Why chosen:** Uses `metadata.affected_orders` + Silver `_batch_id` audit tags to recompute **full current Silver totals for only affected `order_id`s**, then `MERGE`s into Gold keyed on `order_id` (updating `UNPAID_PENDING` $\rightarrow$ `MATCHED` and moving late-resolved `ORPHAN_PAYMENT` rows out of `(0, 0)`).
- **3. Alternatives:** Full rebuild of `fact_order_reconciliation` on every batch (simpler, prohibitive compute cost at scale), blind incremental addition `paid_total += batch_payment` (**breaks idempotency on replay!**).
- **4. Limitations:** Requires accurate tracking of `affected_orders` (mitigated by fallback `_batch_id` scanning and `reconcile_mode='full'` option).
- **5. Production improvement:** Leverage Delta **Change Data Feed (CDF)** (`table_changes()`) instead of a custom `affected_orders` table.

### 1.10 Pre-Aggregation Before Joining (`items` & `payments`)
- **Simple explanation:** Adding up an order's items into one total and its payments into one total *before* putting them side by side.
- **1. Problem solved:** Joining `orders` directly to both `order_items` ($M$ rows) and `order_payments` ($N$ rows) causes an $M \times N$ Cartesian explosion, multiplying revenue totals.
- **2. Why chosen:** Guarantees `1:1` joins against `orders` and strict **1 row per `order_id`** in `fact_order_reconciliation`.
- **3. Alternatives:** Correlated subqueries or window functions (`DISTINCT` workarounds, harder to optimize and error-prone).
- **4. Limitations:** Pre-aggregated Gold fact table intentionally omits item-level (`product_id`, `seller_id`) and payment-method (`payment_type`) detail (handled via Silver or a separate item/payment view).
- **5. Production improvement:** Keep `fact_order_reconciliation` at order grain and add sibling `fact_order_items` / `fact_order_payments` Gold tables if BI drills down to SKU/seller level.

### 1.11 Batch Coordination & Out-of-Order Arrival
- **Simple explanation:** Making sure missing or delayed files don't break numbers or drop payments whose orders haven't arrived yet.
- **1. Problem solved:** Delayed payments (Batch 2) or orphan payments arriving before/without `orders` must not crash joins or get silently dropped.
- **2. Why chosen:** Azure Function coordinates batch readiness, Silver retains unmatched child records in partition `(0, 0)`, and Gold uses outer join driving from `affected_orders` so both `UNPAID_PENDING` and `ORPHAN_PAYMENT` persist cleanly.
- **3. Alternatives:** Strict arrival-order blocking (stalls pipeline if one service lags).
- **4. Limitations:** Batch-level manifest coordination is custom Python logic rather than an enterprise workflow DAG state machine.
- **5. Production improvement:** Use Stateful Orchestration (Durable Functions / Dagster / Airflow asset sensors) + watermarking SLAs for delayed entities.

### 1.12 Partitioning by `(purchase_year, purchase_month)`
- **Simple explanation:** Storing orders in separate year/month folders so a query for January 2018 skips reading every other month.
- **1. Problem solved:** Unpartitioned analytical scans read the entire dataset even when analysts filter to a single month.
- **2. Why chosen:** Required by specification (`purchase_year`, `purchase_month`); directly enables Delta Lake partition pruning and dramatically reduces `Bytes Scanned`.
- **3. Alternatives:** Unpartitioned + Z-Order / Liquid Clustering (note: Databricks Liquid Clustering is often preferred over physical Hive-style partitioning for smaller tables < 1 TB, whereas explicit `PARTITIONED BY` directly satisfies the hackathon's partition-pruning requirement).
- **4. Limitations:** Olist (~100k rows) is relatively small, so per-month Parquet files may be tiny (KB range), reducing pruning ratio slightly compared to multi-TB tables.
- **5. Production improvement:** Combine coarse `purchase_year`/`purchase_month` partitioning (or Liquid Clustering) with `OPTIMIZE` compaction.

### 1.13 Row-Level Quarantine vs. Message-Level DLQ
- **Simple explanation:** A bad row inside a valid spreadsheet goes to the `quarantine/` table with an explanation; an unreadable/corrupted file goes to the Queue's DLQ.
- **1. Problem solved:** Stopping an entire 100k-row CSV because 2% of rows have negative prices loses business visibility, while letting corrupt non-CSV files retry forever stalls the queue.
- **2. Why chosen:** Matches real-world fault boundaries: Stage 1 protects pipeline liveness (DLQ); Stage 2 protects data quality & auditability (`quarantine/` + `error_reason`).
- **3. Alternatives:** Fail-fast pipeline (blocks all downstream analytics on any dirty row) or silent drop (`DROP` bad rows without auditing—explicitly forbidden).
- **4. Limitations:** Quarantined rows require manual or automated remediation workflow to re-inject after upstream fixes.
- **5. Production improvement:** Build automated quarantine replay pipelines and alert on quarantine rate spikes (`> 5%`).

### 1.14 Terraform (Infrastructure as Code)
- **Simple explanation:** A blueprint file that builds all cloud buckets, queues, and permissions automatically with one command instead of manual clicking.
- **1. Problem solved:** Manual Azure Portal setup is slow, unrepeatable, and causes environment drift across team members.
- **2. Why chosen:** Declarative, version-controlled in Git, cloud-agnostic skillset, directly satisfies Demo 1.
- **3. Alternatives:** Azure Bicep / ARM templates (Azure-only), manual `az cli` imperative scripts.
- **4. Limitations:** Hackathon local state requires care not to commit `.tfstate` to Git.
- **5. Production improvement:** Store Terraform state in a remote locked Azure Storage backend and deploy via GitHub Actions with `plan`/`apply` approvals.

### 1.15 Managed Identity & Least-Privilege RBAC (Zero Hardcoded Secrets)
- **Simple explanation:** Giving each Azure service its own built-in ID badge scoped only to the exact folders/queues it needs—no passwords in code.
- **1. Problem solved:** Hardcoded storage keys or SAS tokens in GitHub lead to credential leaks and over-privileged blast radius.
- **2. Why chosen:** Microsoft Entra Managed Identities + RBAC (`Storage Blob Data Contributor`, `Service Bus Data Receiver`, etc.) eliminate secrets in source code.
- **3. Alternatives:** Key Vault secrets / SAS tokens (still require rotation and secret management overhead).
- **4. Limitations:** On restricted student Azure tenants, Unity Catalog Access Connectors or custom RBAC roles may need admin delegation.
- **5. Production improvement:** Enforce GitHub Secret Scanning / pre-commit hooks, Private Link, and Azure Policy denying shared-key storage access.

### 1.16 Bronze Storage Lifecycle Policy (30-Day Expiration / Tiering)
- **Simple explanation:** Automatically moving or deleting old raw CSVs in `bronze/` after 30 days because cleaned copies already live in `silver/`.
- **1. Problem solved:** Raw ingestion landing zones grow forever and inflate cloud storage bills unnecessarily.
- **2. Why chosen:** Built-in ADLS Gen2 Lifecycle Management policy enforces 30-day archive/expiration declaratively in Terraform with zero runtime compute cost.
- **3. Alternatives:** Scheduled deletion script (requires extra compute/maintenance).
- **4. Limitations:** Once raw Bronze files expire after 30 days, full raw-from-CSV replay is no longer possible unless archived to Cool/Cold/Archive tier first.
- **5. Production improvement:** Move `bronze/` to **Cool/Archive tier at 30 days** and expire after 365 days (or per regulatory retention).

### 1.17 Spark SQL vs. dbt
- **Simple explanation:** Writing Gold SQL transformations directly in Databricks Spark SQL notebooks instead of setting up an extra external tool (`dbt`).
- **1. Problem solved:** Avoiding 30–45 minutes of extra CLI, warehouse token, and YAML config complexity under a 4-hour hackathon constraint.
- **2. Why chosen:** Native Spark SQL + Delta `MERGE` + `replaceWhere` executes immediately inside Databricks Workflows and shares the same Spark/SQL Warehouse engine.
- **3. Alternatives:** `dbt-databricks` (best practice in larger analytics teams for modular SQL models, docs, and schema tests).
- **4. Limitations:** Less out-of-the-box DAG lineage documentation than dbt.
- **5. Production improvement:** Migrate `processing/gold_reconciliation.py` and `processing/monthly_kpis.py` SQL logic into versioned `dbt` incremental models with automated CI tests.

---

## 2. Member 4 Gold-Layer Specific Decisions

1. **Zero-Value Order Precedence (`UNPAID_PENDING` before `MATCHED`):** If an order exists in `silver.orders` with missing items (`expected_total = 0.00`) and zero payments (`paid_total = 0.00`), checking `|0 - 0| <= 0.01` first would falsely mark it `MATCHED`. Checking `order exists AND paid_total = 0.00` $\rightarrow$ `UNPAID_PENDING` **before** `MATCHED` guarantees unpaid orders never masquerade as reconciled.
2. **Signed Fractional `delivery_delay_days`:** Using `TIMESTAMPDIFF(SECOND, estimated, delivered) / 86400.0` as `DECIMAL(10,2)` (early = negative, late = positive, `NULL` if delivered date is missing) stays 100% consistent with `is_late_delivery` (`delivered > estimated`) even when Olist deliveries occur hours after midnight (`00:00:00`) on the estimated date.
3. **KPI Denominator Rules & Orphan Exclusion:** `agg_state_monthly_kpis` excludes `ORPHAN_PAYMENT` rows (`customer_state IS NULL`) so missing states do not distort regional GMV/mismatch metrics, while `ORPHAN_PAYMENT` remains fully auditable in `fact_order_reconciliation`. `late_delivery_rate_pct` divides by `COUNT(is_late_delivery)` (ignoring `NULL` undelivered/canceled orders) so open orders do not artificially lower late-delivery rates.
4. **Full Partition Recomputation via `replaceWhere`:** `processing/monthly_kpis.py` recomputes complete affected `(purchase_year, purchase_month)` partitions from `fact_order_reconciliation` rather than adding deltas to existing KPIs, guaranteeing idempotency across `COUNT(DISTINCT customer_unique_id)` and percentage rates.

---

## 3. Implemented Features vs. Proposed Production Improvements (Section 12)

| Area | Implemented in Hackathon MVP | Future Production Improvement |
| :--- | :--- | :--- |
| **Orchestration** | Azure Function triggered by Service Bus triggering Databricks Workflow | Durable Functions / ADF with async callbacks, SLA timeouts, and batch-state locking |
| **Incremental Tracking** | `metadata.affected_orders` + `_batch_id` fallback + Delta `MERGE` | Delta Change Data Feed (CDF) across Silver $\rightarrow$ Gold |
| **KPI Aggregation** | Partition-level full recomputation via `replaceWhere` | Streaming/Materialized Views or incremental `MERGE` with HyperLogLog/sketching if scale demands |
| **Data Quality & Testing** | Row-level quarantine (`error_reason`) + Python unit/idempotency tests | Great Expectations / DLT expectations / automated CI/CD PR gates |
| **Schema Governance** | Locked manual contract (`docs/interfaces.md`) | Schema Registry / controlled Delta schema evolution + Unity Catalog lineage |
| **Storage Optimization** | Delta Lake partitioned by `(purchase_year, purchase_month)` + Bronze 30-day lifecycle | Scheduled `OPTIMIZE` / Z-Order / Liquid Clustering + `VACUUM` + Cost/DBU budget alerts |
| **Security & Networking** | Least-privilege RBAC, Managed Identity, `.gitignore`, zero secrets | Private Endpoints / VNet injection, Key Vault secret scopes, GitHub Secret Scanning |
| **Observability** | Structured JSON logs + `DESCRIBE HISTORY` + SQL Warehouse Query Profile | Unified Azure Monitor Workbooks, automated PagerDuty/Teams alerts on DLQ `> 0` or latency spikes |
