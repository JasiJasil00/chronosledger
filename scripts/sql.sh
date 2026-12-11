#!/usr/bin/env bash
# Run a read-only SQL query against the cloud SQL endpoint (DuckDB in the Azure Function).
# Usage:  ./scripts/sql.sh "SELECT COUNT(*) FROM gold.fact_order_reconciliation"
set -euo pipefail
RG="${RG:-chronosledger-rg}"; APP="${APP:-func-chronos-emadm}"
KEY="${SQL_KEY:-$(az functionapp keys list -g "$RG" -n "$APP" --query functionKeys.default -o tsv)}"
BODY=$(python3 -c 'import json,sys; print(json.dumps({"query": sys.argv[1]}))' "$1")
curl -sS -X POST "https://$APP.azurewebsites.net/api/sql?code=$KEY" -H "Content-Type: application/json" -d "$BODY" \
 | python3 -c '
import json, sys
r = json.load(sys.stdin)
if "error" in r:
    print("ERROR:", r["error"]); sys.exit(1)
print(" | ".join(r["columns"]))
for row in r["rows"]:
    print(" | ".join(str(v) for v in row))
n, ms, b, f = len(r["rows"]), r["elapsed_ms"], r["bytes_read_from_storage"], r["files_read"]
print("\n-- %d row(s), %s ms, bytes read from storage: %s in %s file(s)" % (n, ms, format(b, ","), f))'
