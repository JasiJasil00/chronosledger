# ChronosLedger — Official Live Demonstration Script

Use this runbook during the live panel evaluation to hit all 5 mandatory demos cleanly without missing any proof.

---

## Pre-Demo Readiness Checklist (5 Minutes Before Presenting)

1. Confirm Databricks SQL Warehouse is **Running** (`2X-Small`, `SET use_cached_result = false` ready in SQL Editor).
2. Confirm Gold tables are freshly reset or ready for Batch 1 upload.
3. Open 4 browser tabs:
   - Tab 1: GitHub repository / `infrastructure/*.tf` (Member 1)
   - Tab 2: Azure Portal (Resource Group, ADLS Gen2, Service Bus Queue + DLQ)
   - Tab 3: Azure Databricks Workflows / Run History
   - Tab 4: Databricks SQL Editor loaded with `analytics/demo_queries.sql` & `analytics/partition_pruning.sql`

---

## Demo 1 — IaC & Security (Lead: Member 1, Supported by All)

1. Show `infrastructure/*.tf` (`main.tf`, `providers.tf`, `variables.tf`, `outputs.tf`).
2. Show deployed Azure resources in Azure Portal: ADLS Gen2 (with Hierarchical Namespace), Event Grid subscription, Service Bus Queue + DLQ, Azure Function, Databricks Workspace, and **30-day lifecycle policy on `bronze/`**.
3. Show least-privilege IAM/RBAC assignments (Managed Identity on Function/Databricks, Uploader scoped to `bronze/`).
4. Verify in Git repo that `.gitignore` excludes `.env`, `*.tfstate`, `*.tfvars`, `local.settings.json` and **zero credentials** exist in code.

---

## Demo 2 — Batch 1 $\rightarrow$ Batch 2 State Transition (Leads: Member 2 & Member 4)

### Part A: Upload Batch 1
1. Member 2 runs:
   ```bash
   python producer/uploader.py --batch 1
   ```
2. Show Event Grid $\rightarrow$ Service Bus $\rightarrow$ Azure Function $\rightarrow$ Databricks Workflow triggering automatically (no manual Databricks click).
3. **Member 4 executes `analytics/demo_queries.sql` Sections 1 & 2A–2B in SQL Warehouse:**
   - Show Silver tables populated (`orders`, `order_items`, `payments`, `customers`).
   - Show initial `reconciliation_status` distribution:
     - `UNPAID_PENDING` count: `[CAPTURE LIVE COUNT]`
   - Copy **3–5 specific `order_id`s** from Query 2B (`expected_total > 0` and `paid_total = 0.00`) and paste them into Query 2C:
     - Tracked IDs: `[PASTE 3-5 ORDER_IDs HERE]`

### Part B: Upload Batch 2
1. Member 2 runs:
   ```bash
   python producer/uploader.py --batch 2
   ```
2. Wait for automatic Databricks Workflow run to succeed.
3. **Member 4 executes `analytics/demo_queries.sql` Sections 1, 2C, 4B, 5A, 5C:**
   - Run **Query 2C** with the exact tracked `order_id`s to prove they moved from `UNPAID_PENDING` $\rightarrow$ `MATCHED` (or `AMOUNT_MISMATCH`) with updated `paid_total` and `last_updated_batch_id = 'batch_002'`.
   - Show **`ORPHAN_PAYMENT`** rows via Query 4B (`[CAPTURE COUNT & PAID_TOTAL]`).
   - Show updated **`gold.agg_state_monthly_kpis`** (Query 5A) and **`gold.v_payment_method_breakdown`** (Query 5C).

---

## Demo 3 — Idempotency Proof (Leads: Member 2 & Member 4)

### Before Replay (Capture Exact Baseline)
Run `analytics/demo_queries.sql` **Section 1, 3A, 3B, 3C** and record:

| Metric | Before Replay | After Batch 2 Replay | Match? |
| :--- | :--- | :--- | :--- |
| `silver.payments` row count | `[CAPTURE]` | `[CAPTURE]` | Must match |
| `gold.fact_order_reconciliation` row count | `[CAPTURE]` | `[CAPTURE]` | Must match |
| `SUM(expected_total)` | `[CAPTURE]` | `[CAPTURE]` | Must match |
| `SUM(paid_total)` | `[CAPTURE]` | `[CAPTURE]` | Must match |
| `MATCHED` / `UNPAID_PENDING` / `AMOUNT_MISMATCH` / `ORPHAN_PAYMENT` counts | `[CAPTURE]` | `[CAPTURE]` | Must match |
| Duplicate `order_id` count (Query 3C) | `0` | `0` | Must be `0` |

### Replay Batch 2 Live
1. Member 2 runs:
   ```bash
   python producer/uploader.py --batch 2 --replay
   ```
2. Wait for the new `BlobCreated` event $\rightarrow$ Databricks Workflow completion.
3. Re-run **Sections 1, 3A, 3B, 3C** and show all counts and revenue totals remain **100% unchanged**.
4. **Defense point:** Explain that Member 3 deduplicates by natural keys via Delta `MERGE`, and Member 4 reads the *complete current Silver state* for affected `order_id`s before executing `MERGE INTO` Gold—never adding `paid_total += new_payment` blindly.

---

## Demo 4 — Quarantine & Dead-Letter Queue (Leads: Member 3 & Member 2, Verified by Member 4)

1. **Row-Level Quarantine Proof:**
   - Member 4 runs **Query 4A** in `analytics/demo_queries.sql` to display invalid rows grouped by `error_reason` (`null_order_id`, `negative_price`, `negative_freight`, `non_positive_payment`, `invalid_timestamp`).
   - Compare quarantined row counts against Member 2's `manifest.json` injected count (explaining any baseline invalid rows already present in Olist if applicable).
2. **Message/File-Level DLQ Proof:**
   - Member 2 uploads a malformed file:
     ```bash
     python producer/uploader.py --malformed
     ```
   - Show Service Bus **Dead-Letter Queue** message count incrementing in Azure Portal while the main pipeline stays healthy and processes valid files without stalling.
3. **Key distinction to explain to panel:**
   - **Quarantine (Stage 2):** Valid file format, individual bad rows $\rightarrow$ isolated in `quarantine/` with `error_reason`, pipeline succeeds.
   - **DLQ (Stage 1):** Unreadable file or corrupt event message $\rightarrow$ exceeds Service Bus max delivery retries and routes to DLQ so poison messages never block the queue.

---

## Demo 5 — Partition Pruning Proof (Lead: Member 4)

1. Open **Databricks SQL Editor** connected to your **SQL Warehouse**.
2. Open `analytics/partition_pruning.sql`.
3. Run **`SET use_cached_result = false;`** so cached results do not hide real storage reads.
4. Run **Query A (Unfiltered Full Scan)**:
   - Open **Query Profile** $\rightarrow$ Scan operator $\rightarrow$ record **Actual Bytes Scanned**: `[CAPTURE FULL_BYTES]`
5. Run **Query B (Filtered: `WHERE purchase_year = 2018 AND purchase_month = 1`)**:
   - Open **Query Profile** $\rightarrow$ Scan operator $\rightarrow$ record **Actual Bytes Scanned**: `[CAPTURE FILTERED_BYTES]`
6. Compute reduction live:
   $$\text{Reduction (\%)} = \frac{\text{Full Scan Bytes} - \text{Filtered Scan Bytes}}{\text{Full Scan Bytes}} \times 100 = [\text{CALCULATE LIVE}]\%$$
7. Show `EXPLAIN FORMATTED` output displaying `PartitionFilters: [isnotnull(purchase_year...), (purchase_year = 2018), (purchase_month = 1)]`.
8. **Defense point:** Explain that partitioning physically stores data in `purchase_year=YYYY/purchase_month=M/` folders inside ADLS Gen2, letting Delta Lake skip non-matching directories before reading Parquet files—cutting I/O latency and compute cost.
