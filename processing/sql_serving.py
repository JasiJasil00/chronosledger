"""
Cloud SQL serving for the fallback architecture: DuckDB inside the Azure Function.

Gold/Silver Parquet in ADLS is exposed as SQL views with the same names the team's
SQL files use (gold.fact_order_reconciliation, silver.payments, ...). Tables are
Arrow datasets with Hive partitioning, so a WHERE on purchase_year/purchase_month is
pushed down and only the matching partition folders are opened (partition pruning).

Every response reports the bytes actually read from storage for that query, measured
by wrapping the file handles (no cache: datasets are rebuilt per request).
"""
from __future__ import annotations

import re
import time
from decimal import Decimal

from processing.lake_io import Lake

TABLES = {
    "gold.fact_order_reconciliation": "gold/fact_order_reconciliation",
    "gold.agg_state_monthly_kpis": "gold/agg_state_monthly_kpis",
    "silver.orders": "silver/orders",
    "silver.order_items": "silver/order_items",
    "silver.payments": "silver/payments",
    "silver.customers": "silver/customers",
}
READ_ONLY = re.compile(r"^\s*(select|with|explain|describe|show|summarize|pragma\s+show)\b", re.I | re.S)
MAX_ROWS = 1000


def _jsonable(v):
    if isinstance(v, Decimal):
        return float(v)
    if hasattr(v, "isoformat"):
        return v.isoformat()
    return v


def run_sql(query: str, lake: Lake | None = None) -> dict:
    import duckdb

    if not READ_ONLY.match(query or ""):
        raise ValueError("Only read-only queries are allowed (SELECT / WITH / EXPLAIN / DESCRIBE / SHOW).")
    lake = lake or Lake.from_env(count_reads=True)

    con = duckdb.connect()
    con.execute("CREATE SCHEMA gold; CREATE SCHEMA silver;")
    storage = {}
    for name, path in TABLES.items():
        files = lake.table_files(path)
        dset = lake.dataset(path)
        if dset is None:
            continue
        alias = name.replace(".", "__")
        con.register(alias, dset)
        con.execute(f"CREATE VIEW {name} AS SELECT * FROM {alias}")
        storage[name] = {"files": len(files), "bytes": sum(files.values())}
    # quarantine.<table>: rejected rows with error_reason (all columns are strings)
    con.execute("CREATE SCHEMA quarantine;")
    import pyarrow.dataset as ds
    for table in ("orders", "order_items", "payments", "customers"):
        files = lake.table_files(f"quarantine/{table}")
        if files:
            con.register(f"quarantine__{table}", ds.dataset(sorted(files), filesystem=lake.pafs, format="parquet"))
            con.execute(f"CREATE VIEW quarantine.{table} AS SELECT * FROM quarantine__{table}")
            storage[f"quarantine.{table}"] = {"files": len(files), "bytes": sum(files.values())}
    if "silver.payments" in storage:
        con.execute("""
            CREATE VIEW gold.v_payment_method_breakdown AS
            SELECT payment_type, COUNT(*) AS transaction_count,
                   CAST(COALESCE(SUM(payment_value), 0) AS DECIMAL(18,2)) AS total_payment_value
            FROM silver.payments GROUP BY payment_type""")
    # analysts may read our views only - no local files, no extensions, no network
    con.execute("SET enable_external_access = false")
    con.execute("SET lock_configuration = true")

    if lake.counter:  # schema discovery above may have read footers; measure the query only
        lake.counter.bytes_read = 0
        lake.counter.files_opened = set()
    start = time.time()
    cur = con.execute(query)
    columns = [d[0] for d in cur.description] if cur.description else []
    rows = cur.fetchmany(MAX_ROWS + 1)
    elapsed_ms = round((time.time() - start) * 1000, 1)

    return {
        "columns": columns,
        "rows": [[_jsonable(v) for v in r] for r in rows[:MAX_ROWS]],
        "truncated": len(rows) > MAX_ROWS,
        "elapsed_ms": elapsed_ms,
        "bytes_read_from_storage": lake.counter.bytes_read if lake.counter else None,
        "files_read": len(lake.counter.files_opened) if lake.counter else None,
        "table_storage": storage,
    }
