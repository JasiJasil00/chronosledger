"""
ChronosLedger - Azure-native fallback pipeline (Pandas + PyArrow, no Spark).

Runs inside the Azure Function when PROCESSING_ENGINE=functions.
Re-uses Member 3's processing/schemas.py + processing/validation.py (same rules)
and Member 4's Gold reconciliation / KPI definitions (same SQL semantics).

Bronze CSV --validate--> Quarantine (invalid rows, with error_reason)
          --dedupe + upsert by natural key--> Silver (partitioned Parquet)
          --affected order_ids--> Gold fact_order_reconciliation (incremental, partition replace)
          --affected months--> Gold agg_state_monthly_kpis (partition replace)
          + metadata: affected_orders, processing_metrics, batch_processing_status

Idempotency: Silver is an upsert keyed on the natural key (incoming wins), Gold is
recomputed from the COMPLETE current Silver state for affected orders (never adds
amounts to stored totals), so replaying a batch leaves counts and totals unchanged.
"""
from __future__ import annotations

import logging
import re
import time
from datetime import datetime, timezone
from decimal import Decimal

import pandas as pd
import pyarrow as pa

from processing.lake_io import PARTITION_COLS, Lake
from processing.schemas import get_table_spec
from processing.validation import validate_row

logger = logging.getLogger("chronosledger.pipeline")

TABLE_FILES = {
    "orders": "orders.csv",
    "customers": "customers.csv",
    "order_items": "order_items.csv",
    "payments": "payments.csv",
}
PROCESS_ORDER = ["orders", "customers", "order_items", "payments"]
UNKNOWN_PARTITION = 0  # documented "unknown" partition: purchase_year=0/purchase_month=0
INT_FLOAT_RE = re.compile(r"^-?\d+\.0+$")
TOLERANCE_CENTS = 1  # |expected - paid| <= 0.01


class MalformedBatchError(Exception):
    """Batch cannot be processed (missing files / row-count mismatch). Goes to the DLQ."""


# --------------------------------------------------------------------------- #
# Helpers
# --------------------------------------------------------------------------- #
def _now() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def _typed_frame(table: str, df: pd.DataFrame) -> pd.DataFrame:
    """Give Silver columns stable dtypes so old + new rows concatenate cleanly."""
    spec = get_table_spec(table)
    out = df.copy()
    for col, cs in spec.columns.items():
        if col not in out.columns:
            out[col] = None
        if cs.data_type == "timestamp":
            out[col] = pd.to_datetime(out[col], errors="coerce")
        elif cs.data_type == "integer":
            out[col] = pd.to_numeric(out[col], errors="coerce").astype("Int64")
        elif cs.data_type == "float":
            out[col] = pd.to_numeric(out[col], errors="coerce").astype("float64")
        else:
            out[col] = out[col].astype("string")
    return out


def _normalise_raw(table: str, raw: pd.DataFrame) -> pd.DataFrame:
    """CSV writers turn int columns containing blanks into floats ("1.0"); undo that."""
    spec = get_table_spec(table)
    raw = raw.copy()
    for col, cs in spec.columns.items():
        if cs.data_type == "integer" and col in raw.columns:
            raw[col] = raw[col].map(lambda v: v.split(".")[0] if isinstance(v, str) and INT_FLOAT_RE.match(v) else v)
    return raw


def _cents(series: pd.Series) -> pd.Series:
    return (series.astype("float64") * 100).round().astype("Int64")


def _dec(cents: pd.Series) -> pa.Array:
    return pa.array([None if pd.isna(c) else Decimal(int(c)).scaleb(-2) for c in cents],
                    type=pa.decimal128(18, 2))


def _from_dec(series: pd.Series) -> pd.Series:
    return series.map(lambda d: None if d is None or pd.isna(d) else int(Decimal(d) * 100)).astype("Int64")


def _partitions(df: pd.DataFrame) -> set[tuple[int, int]]:
    if df.empty:
        return set()
    return {(int(y), int(m)) for y, m in df[PARTITION_COLS].drop_duplicates().itertuples(index=False)}


# --------------------------------------------------------------------------- #
# Bronze -> Silver
# --------------------------------------------------------------------------- #
def validate_table(table: str, raw: pd.DataFrame, source_file: str, batch_id: str, ts: datetime):
    raw = _normalise_raw(table, raw)
    good, bad = [], []
    for rec in raw.to_dict("records"):
        cleaned, errors = validate_row(table, rec)
        if errors:
            bad.append({**{k: (None if v is None else str(v)) for k, v in rec.items()},
                        "error_reason": "; ".join(errors), "source_file": source_file,
                        "batch_id": batch_id, "processing_timestamp": ts})
        else:
            good.append(cleaned)
    valid = _typed_frame(table, pd.DataFrame(good, columns=list(get_table_spec(table).columns)))
    return valid, pd.DataFrame(bad)


def dedupe_batch(table: str, valid: pd.DataFrame):
    """Exact duplicates dropped; key conflicts -> deterministic: LAST row in the file wins."""
    key = list(get_table_spec(table).natural_key)
    before = len(valid)
    valid = valid.drop_duplicates(keep="first")
    exact_dupes = before - len(valid)
    conflicts = int(valid.duplicated(subset=key, keep="last").sum())
    valid = valid.drop_duplicates(subset=key, keep="last")
    return valid.reset_index(drop=True), exact_dupes, conflicts


def upsert_silver(lake: Lake, table: str, incoming: pd.DataFrame, orders_partition: pd.DataFrame | None):
    spec = get_table_spec(table)
    key = list(spec.natural_key)
    existing = lake.read_table(f"silver/{table}")
    if not existing.empty:
        existing = existing.drop(columns=[c for c in PARTITION_COLS if c in existing.columns])
        existing = _typed_frame(table, existing).astype({"batch_id": "string", "source_file": "string"})

    existing_keys = set(map(tuple, existing[key].astype(str).values)) if not existing.empty else set()
    incoming_keys = set(map(tuple, incoming[key].astype(str).values))
    updated = len(incoming_keys & existing_keys)
    inserted = len(incoming_keys - existing_keys)

    if existing.empty:
        combined = incoming.copy()
    elif incoming.empty:
        combined = existing.copy()
    else:
        combined = pd.concat([existing, incoming], ignore_index=True)
    combined = combined.drop_duplicates(subset=key, keep="last").reset_index(drop=True)

    # purchase_year / purchase_month: from the order (never invented); unknown -> 0/0
    if table == "orders":
        ts = combined["order_purchase_timestamp"]
        combined["purchase_year"] = ts.dt.year.fillna(UNKNOWN_PARTITION).astype("int32")
        combined["purchase_month"] = ts.dt.month.fillna(UNKNOWN_PARTITION).astype("int32")
    else:
        join_col = "customer_id" if table == "customers" else "order_id"
        lookup = orders_partition.drop_duplicates(subset=[join_col])[[join_col, *PARTITION_COLS]]
        combined = combined.merge(lookup, on=join_col, how="left")
        for c in PARTITION_COLS:
            combined[c] = combined[c].fillna(UNKNOWN_PARTITION).astype("int32")

    # Full rewrite of the table: partitions are corrected automatically when a late
    # order arrives (an orphan payment moves from 0/0 to its real month).
    lake.write_partitions(f"silver/{table}", pa.Table.from_pandas(combined, preserve_index=False),
                          full_rewrite=True)
    return combined, inserted, updated


# --------------------------------------------------------------------------- #
# Silver -> Gold
# --------------------------------------------------------------------------- #
GOLD_FACT = "gold/fact_order_reconciliation"
GOLD_KPI = "gold/agg_state_monthly_kpis"


def compute_fact_rows(affected: set[str], silver: dict[str, pd.DataFrame], batch_id: str, ts: datetime) -> pd.DataFrame:
    """Member 4's reconciliation SQL, in Pandas. Items and payments are pre-aggregated
    per order BEFORE joining (no item x payment Cartesian double counting)."""
    base = pd.DataFrame({"order_id": sorted(affected)}, dtype="string")
    orders = silver["orders"][silver["orders"]["order_id"].isin(affected)]
    items = silver["order_items"][silver["order_items"]["order_id"].isin(affected)]
    pays = silver["payments"][silver["payments"]["order_id"].isin(affected)]

    items_agg = (items.assign(c=_cents(items["price"]) + _cents(items["freight_value"]))
                 .groupby("order_id", as_index=False)["c"].sum().rename(columns={"c": "expected_cents"}))
    pays_agg = (pays.assign(c=_cents(pays["payment_value"]))
                .groupby("order_id", as_index=False)["c"].sum().rename(columns={"c": "paid_cents"}))
    cust = silver["customers"][["customer_id", "customer_unique_id", "customer_state"]].drop_duplicates("customer_id")

    o_cols = ["order_id", "customer_id", "order_status", "order_purchase_timestamp",
              "order_delivered_customer_date", "order_estimated_delivery_date", *PARTITION_COLS]
    df = (base.merge(orders[o_cols].assign(_has_order=True), on="order_id", how="left")
              .merge(cust, on="customer_id", how="left")
              .merge(items_agg, on="order_id", how="left")
              .merge(pays_agg, on="order_id", how="left"))
    df["_has_order"] = df["_has_order"].astype("boolean").fillna(False).astype(bool)
    df["expected_cents"] = df["expected_cents"].fillna(0).astype("Int64")
    df["paid_cents"] = df["paid_cents"].fillna(0).astype("Int64")

    # keep real orders, and orphan payments with money attached
    df = df[df["_has_order"] | (df["paid_cents"] > 0)].copy()

    has, paid, exp = df["_has_order"], df["paid_cents"], df["expected_cents"]
    status = pd.Series("AMOUNT_MISMATCH", index=df.index, dtype="string")
    status[has & ((exp - paid).abs() <= TOLERANCE_CENTS)] = "MATCHED"
    status[has & (paid == 0)] = "UNPAID_PENDING"        # precedence over MATCHED (zero-value orders)
    status[~has & (paid > 0)] = "ORPHAN_PAYMENT"
    df["reconciliation_status"] = status

    delivered, estimated = df["order_delivered_customer_date"], df["order_estimated_delivery_date"]
    evaluable = delivered.notna() & estimated.notna()
    df["is_late_delivery"] = pd.Series(pd.NA, index=df.index, dtype="boolean")
    df.loc[evaluable, "is_late_delivery"] = (delivered > estimated)[evaluable]
    delay = ((delivered - estimated).dt.total_seconds() / 86400).round(2)
    df["delivery_delay_days"] = delay.where(evaluable)   # negative = delivered early; NULL if not evaluable

    for c in PARTITION_COLS:
        df[c] = df[c].fillna(UNKNOWN_PARTITION).astype("int32")
    df["last_updated_batch_id"] = batch_id
    df["reconciled_at"] = ts
    return df.drop(columns=["_has_order"]).reset_index(drop=True)


def fact_to_arrow(df: pd.DataFrame) -> pa.Table:
    out = df.drop(columns=["expected_cents", "paid_cents"]).copy()
    t = pa.Table.from_pandas(out, preserve_index=False)
    t = t.append_column("expected_total", _dec(df["expected_cents"]))
    t = t.append_column("paid_total", _dec(df["paid_cents"]))
    return t


def read_gold_fact(lake: Lake) -> pd.DataFrame:
    g = lake.read_table(GOLD_FACT)
    if g.empty:
        return g
    g["expected_cents"] = _from_dec(g.pop("expected_total"))
    g["paid_cents"] = _from_dec(g.pop("paid_total"))
    return g


def compute_kpis(fact: pd.DataFrame, months: set[tuple[int, int]], ts: datetime) -> pa.Table:
    f = fact[(fact["reconciliation_status"] != "ORPHAN_PAYMENT") & fact["customer_state"].notna()]
    f = f[[(int(y), int(m)) in months for y, m in zip(f["purchase_year"], f["purchase_month"])]]
    if f.empty:
        return pa.table({})
    f = f.assign(mismatch=(f["reconciliation_status"] == "AMOUNT_MISMATCH").astype(int),
                 late=f["is_late_delivery"].fillna(False).astype(int),
                 evaluable=f["is_late_delivery"].notna().astype(int))
    g = f.groupby(["purchase_year", "purchase_month", "customer_state"], as_index=False).agg(
        total_orders=("order_id", "count"),
        expected_cents=("expected_cents", "sum"),
        paid_cents=("paid_cents", "sum"),
        unique_customers=("customer_unique_id", "nunique"),     # persistent customer, not per-order customer_id
        amount_mismatch_count=("mismatch", "sum"),
        evaluable_delivery_count=("evaluable", "sum"),
        late_delivery_count=("late", "sum"),
    )
    g["mismatch_rate_pct"] = (100.0 * g["amount_mismatch_count"] / g["total_orders"]).round(2)
    g["late_delivery_rate_pct"] = (100.0 * g["late_delivery_count"]
                                   / g["evaluable_delivery_count"].where(g["evaluable_delivery_count"] > 0)).round(2)
    g["updated_at"] = ts
    for c in PARTITION_COLS:
        g[c] = g[c].astype("int32")
    t = pa.Table.from_pandas(g.drop(columns=["expected_cents", "paid_cents"]), preserve_index=False)
    t = t.append_column("total_expected_gmv", _dec(g["expected_cents"]))
    t = t.append_column("total_paid_total", _dec(g["paid_cents"]))
    return t


# --------------------------------------------------------------------------- #
# Orchestration of one batch
# --------------------------------------------------------------------------- #
def run_batch(lake: Lake, base_dir: str, batch_id: str, attempt: str) -> dict:
    """base_dir like 'bronze/batch_001' or 'bronze/batch_002/replays/attempt_x'."""
    t0 = time.time()
    ts = _now()
    manifest = lake.read_json(f"{base_dir}/manifest.json")
    expected = manifest.get("expected_files") or []
    if not expected:
        raise MalformedBatchError(f"{base_dir}/manifest.json has no expected_files")
    missing = [f for f in expected if not lake.exists(f"{base_dir}/{f}")]
    if missing:
        raise MalformedBatchError(f"{base_dir}: files listed in manifest are missing: {missing}")

    metrics: dict = {"batch_id": batch_id, "attempt": attempt, "base_dir": base_dir,
                     "started_at": ts.isoformat() + "Z", "tables": {}}
    incoming_valid: dict[str, pd.DataFrame] = {}
    silver: dict[str, pd.DataFrame] = {}

    for table in PROCESS_ORDER:
        fname = TABLE_FILES[table]
        t_start = time.time()
        if fname in expected:
            raw = lake.read_csv_str(f"{base_dir}/{fname}")
            want = (manifest.get("row_counts") or {}).get(fname)
            if want is not None and int(want) != len(raw):
                raise MalformedBatchError(f"{fname}: manifest says {want} rows, file has {len(raw)}")
            valid, bad = validate_table(table, raw, f"{base_dir}/{fname}", batch_id, ts)
            # quarantine path is keyed by logical batch_id -> retries/replays overwrite, never duplicate
            q_path = f"quarantine/{table}/batch_id={batch_id}/quarantine.parquet"
            if not bad.empty:
                lake.write_parquet_file(q_path, pa.Table.from_pandas(bad.astype("string"), preserve_index=False))
            valid, exact_dupes, conflicts = dedupe_batch(table, valid)
            valid["batch_id"] = pd.Series(batch_id, index=valid.index, dtype="string")
            valid["source_file"] = pd.Series(f"{base_dir}/{fname}", index=valid.index, dtype="string")
            valid["processing_timestamp"] = ts
            incoming_valid[table] = valid
            orders_part = silver.get("orders")
            combined, ins, upd = upsert_silver(lake, table, valid, orders_part)
            metrics["tables"][table] = {"rows_read": len(raw), "valid_rows": len(valid) + exact_dupes + conflicts,
                                        "invalid_rows": len(bad), "duplicate_rows": exact_dupes,
                                        "key_conflicts_resolved": conflicts, "inserted": ins, "updated": upd,
                                        "seconds": round(time.time() - t_start, 2)}
        else:
            if (table != "orders" and "orders.csv" in expected
                    and lake.dataset(f"silver/{table}") is not None):
                # Table not in this batch, but orders changed: re-derive its partitions so a
                # row whose order arrived late moves out of the unknown 0/0 partition.
                empty = _typed_frame(table, pd.DataFrame()).assign(
                    batch_id=pd.Series(dtype="string"), source_file=pd.Series(dtype="string"),
                    processing_timestamp=pd.Series(dtype="datetime64[ns]"))
                combined, _, _ = upsert_silver(lake, table, empty, silver["orders"])
            else:
                combined = lake.read_table(f"silver/{table}")
                if not combined.empty:
                    combined = _typed_frame(table, combined.drop(columns=PARTITION_COLS)).assign(
                        purchase_year=combined["purchase_year"].astype("int32"),
                        purchase_month=combined["purchase_month"].astype("int32"))
            incoming_valid[table] = None
        silver[table] = combined if combined is not None and not combined.empty else _typed_frame(table, pd.DataFrame())

    # ---- affected order ids (incl. orders whose customer changed) -------------
    affected: set[str] = set()
    for table in ("orders", "order_items", "payments"):
        inc = incoming_valid.get(table)
        if inc is not None and not inc.empty:
            affected |= set(inc["order_id"].dropna().astype(str))
    inc_c = incoming_valid.get("customers")
    if inc_c is not None and not inc_c.empty:
        o = silver["orders"]
        affected |= set(o.loc[o["customer_id"].isin(set(inc_c["customer_id"])), "order_id"].astype(str))
    lake.write_parquet_file(f"metadata/affected_orders/batch_id={batch_id}/affected_orders.parquet",
                            pa.table({"order_id": sorted(affected), "batch_id": [batch_id] * len(affected)}))

    # ---- Gold fact: recompute affected orders from COMPLETE Silver, replace partitions ----
    g_start = time.time()
    gold = read_gold_fact(lake)
    staged = compute_fact_rows(affected, silver, batch_id, ts)
    old_rows = gold[gold["order_id"].isin(affected)] if not gold.empty else gold
    touched = _partitions(old_rows) | _partitions(staged)
    rest = gold[~gold["order_id"].isin(affected)] if not gold.empty else gold
    gold_new = pd.concat([rest, staged], ignore_index=True) if not rest.empty else staged
    in_touched = [(int(y), int(m)) in touched for y, m in zip(gold_new["purchase_year"], gold_new["purchase_month"])]
    lake.write_partitions(GOLD_FACT, fact_to_arrow(gold_new[in_touched].reset_index(drop=True)), partitions=touched)

    # ---- Gold KPIs: recompute complete affected months from Gold facts -------
    months = {p for p in touched if p[0] > 0}
    kpi = compute_kpis(gold_new, months, ts)
    lake.write_partitions(GOLD_KPI, kpi, partitions=months)

    metrics["gold"] = {"affected_orders": len(affected), "fact_rows_total": len(gold_new),
                       "partitions_replaced": len(touched), "kpi_months_replaced": len(months),
                       "status_counts": gold_new["reconciliation_status"].value_counts().to_dict(),
                       "seconds": round(time.time() - g_start, 2)}
    metrics["duration_seconds"] = round(time.time() - t0, 2)
    metrics["status"] = "SUCCEEDED"

    lake.write_json(f"metadata/processing_metrics/batch_id={batch_id}/{attempt}.json", metrics)
    status_path = f"metadata/batch_processing_status/{batch_id}.json"
    history = lake.read_json(status_path).get("history", []) if lake.exists(status_path) else []
    history.append({"attempt": attempt, "base_dir": base_dir, "status": "SUCCEEDED",
                    "finished_at": _now().isoformat() + "Z"})
    lake.write_json(status_path, {"batch_id": batch_id, "status": "SUCCEEDED", "history": history})
    logger.info("Batch %s (%s) processed: %s", batch_id, attempt, metrics)
    return metrics
