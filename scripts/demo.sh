#!/usr/bin/env bash
# =============================================================================
# ChronosLedger - full live demo on Azure, from an EMPTY lake to all 5 proofs.
#
#   ./scripts/demo.sh            reset (asks you to type RESET), then run, pausing between steps
#   ./scripts/demo.sh --yes      reset without the prompt
#   NO_PAUSE=1 ./scripts/demo.sh --yes      rehearsal: no prompts, no pauses
#   ./scripts/demo.sh --no-reset             run on top of what is already in the lake
#
# Every query result is saved under evidence/run_<timestamp>/ ; summary.txt holds
# the numbers for slide 10. Nothing here is estimated: all values are read back
# from Azure (SQL endpoint, Service Bus, Storage logs).
# Needs: venv active, data/generated/ present, az login.
# =============================================================================
set -uo pipefail
cd "$(dirname "$0")/.." || exit 1
LAKE=chronoslakeemadm RG=chronosledger-rg SBNS=sb-chronos-emadm QUEUE=bronze-events
LAW=log-chronos-emadm UAMI=id-chronos-emadm-func FUNC=func-chronos-emadm
export AZURE_STORAGE_ACCOUNT_NAME=$LAKE AZURE_STORAGE_FILESYSTEM=bronze
EVID="evidence/run_$(date +%Y%m%d_%H%M%S)"; mkdir -p "$EVID"
SQL=./scripts/sql.sh
MONTH_Y=2018 MONTH_M=1

pause() { [[ "${NO_PAUSE:-0}" == 1 ]] && return 0; read -rp $'\n>>> Press Enter for the next step ' _ </dev/tty; }
title() { printf '\n\033[1;36m=============== %s ===============\033[0m\n' "$*"; }
die()   { printf '\n\033[1;31m!! %s\033[0m\n' "$*"; exit 1; }
q()     { echo "SQL> $2"; $SQL "$2" | tee "$EVID/$1.txt"; }                      # q <evidence-name> <sql>
val()   { $SQL "$1" | sed -n 2p | awk -F' [|] ' '{print $1}'; }                   # first cell of first row
bytes_of() { grep -o 'bytes read from storage: [0-9,]*' "$1" | tr -dc '0-9'; }
dlq()   { az servicebus queue show -g $RG --namespace-name $SBNS -n $QUEUE --query countDetails.deadLetterMessageCount -o tsv; }
summary() { echo "$*" | tee -a "$EVID/summary.txt"; }

runs() {  # finished attempts recorded for a batch (metadata/batch_processing_status/<b>.json history)
  local tmp="/tmp/chronos_status_$$.json"; rm -f "$tmp"
  if az storage blob download --account-name $LAKE -c metadata -n "batch_processing_status/$1.json" \
       --auth-mode login -f "$tmp" -o none --only-show-errors 2>/dev/null; then
    python -c "import json,sys; print(len(json.load(open(sys.argv[1])).get('history', [])))" "$tmp"
  else echo 0; fi
  rm -f "$tmp"
}
wait_run() {  # wait_run <batch_id> <attempts before>
  local t=0
  until [[ $(runs "$1") -gt $2 ]]; do
    (( t >= 600 )) && die "$1 not processed after 10 min: check Portal > $FUNC > Log stream"
    echo "  $(date +%T) Azure Function processing $1 ..."; sleep 15; t=$((t+15))
  done
  echo "  $1 processed by the Azure Function (~${t}s after upload)"
}

# ---------------------------------------------------------------------------
title "0. Pre-flight"
[[ -n "${VIRTUAL_ENV:-}" ]] || die "Activate the venv first: source .venv/bin/activate"
[[ -f data/generated/batch_001/manifest.json && -f data/generated/batch_002/manifest.json ]] \
  || die "No generated batches: run python producer/batch_generator.py"
az account show --query "{user:user.name, subscription:name}" -o table || die "Run az login"
echo "Function state: $(az resource show -g $RG -n $FUNC --resource-type Microsoft.Web/sites --query properties.state -o tsv)"
$SQL "SELECT 'sql endpoint ok' AS status" | head -2 || die "SQL endpoint not answering"

if [[ "${1:-}" != "--no-reset" ]]; then
  title "Reset: empty lake + empty queues"
  if [[ "${1:-}" == "--yes" ]]; then ./scripts/reset_lake.sh --yes; else ./scripts/reset_lake.sh; fi || die "Reset failed"
  sleep 20   # let queue counters settle
fi
pause

# ---------------------------------------------------------------------------
title "DEMO 1 - IaC & security"
echo "-- terraform plan (expect: No changes)"
( cd infrastructure && terraform plan -input=false -no-color -detailed-exitcode > "../$EVID/demo1_terraform_plan.txt" 2>&1 ); rc=$?
tail -3 "$EVID/demo1_terraform_plan.txt"
case $rc in 0) summary "Demo 1: terraform plan = No changes";; 2) summary "Demo 1: terraform plan shows DRIFT (see demo1_terraform_plan.txt)";; *) summary "Demo 1: terraform plan failed (rc=$rc)";; esac
echo "-- verify_deployment.sh"
( cd infrastructure && ./scripts/verify_deployment.sh ) | tee "$EVID/demo1_verify.txt" | grep -E 'OK|FAIL|PASS' | tail -30
echo "-- Function identity: roles (container-scoped)"
PID=$(az identity show -g $RG -n $UAMI --query principalId -o tsv)
az role assignment list --assignee "$PID" --all --query "[].{role:roleDefinitionName, scope:scope}" -o tsv \
  | sed 's#.*/containers/#container: #; s#.*/namespaces/#servicebus: #' | tee "$EVID/demo1_function_roles.txt"
echo "-- secret scan of tracked files"
if git grep -nIE 'AccountKey=|SharedAccessKey=|sig=[A-Za-z0-9%]{20,}|client_secret *= *"' -- . ':!*.md' > "$EVID/demo1_secret_scan.txt"; then
  summary "Demo 1: secret scan FOUND matches (see demo1_secret_scan.txt)"; cat "$EVID/demo1_secret_scan.txt"
else summary "Demo 1: secret scan clean (no keys / connection strings in the repo)"; fi
pause

# ---------------------------------------------------------------------------
title "DEMO 2 - Batch 1 -> Batch 2 state transition"
IDS=$(python -c "import json; print(','.join(\"'%s'\" % i for i in json.load(open('data/generated/batch_001/manifest.json'))['stats']['sample_delayed_order_ids'][:5]))")
echo "$IDS" > "$EVID/demo2_tracked_ids.txt"
STATUS_SQL="SELECT reconciliation_status, COUNT(*) AS orders, SUM(paid_total) AS paid FROM gold.fact_order_reconciliation GROUP BY 1 ORDER BY 1"
TRACK_SQL="SELECT order_id, reconciliation_status, expected_total, paid_total, last_updated_batch_id FROM gold.fact_order_reconciliation WHERE order_id IN ($IDS) ORDER BY order_id"

echo "-- upload Batch 1 (CSVs first, manifest.json last)"
B=$(runs batch_001); python producer/uploader.py --batch 1 || die "Batch 1 upload failed"
wait_run batch_001 "$B"
q demo2_b1_status "$STATUS_SQL"
q demo2_b1_tracked "$TRACK_SQL"
PEND1=$(val "SELECT COUNT(*) FROM gold.fact_order_reconciliation WHERE reconciliation_status = 'UNPAID_PENDING'")
summary "Demo 2: after Batch 1, UNPAID_PENDING = $PEND1"
pause

echo "-- upload Batch 2 (delayed payments + duplicates + orphans + invalid rows)"
B=$(runs batch_002); python producer/uploader.py --batch 2 || die "Batch 2 upload failed"
wait_run batch_002 "$B"
q demo2_b2_status "$STATUS_SQL"
q demo2_b2_tracked "$TRACK_SQL"
q demo2_orphans "SELECT purchase_year, purchase_month, COUNT(*) AS orphan_payments, SUM(paid_total) AS paid FROM gold.fact_order_reconciliation WHERE reconciliation_status = 'ORPHAN_PAYMENT' GROUP BY 1, 2"
PEND2=$(val "SELECT COUNT(*) FROM gold.fact_order_reconciliation WHERE reconciliation_status = 'UNPAID_PENDING'")
TRK=$(val "SELECT COUNT(*) FROM gold.fact_order_reconciliation WHERE order_id IN ($IDS) AND reconciliation_status IN ('MATCHED','AMOUNT_MISMATCH')")
summary "Demo 2: after Batch 2, UNPAID_PENDING = $PEND2 (was $PEND1); tracked orders resolved: $TRK of 5"
pause

# ---------------------------------------------------------------------------
title "DEMO 4a - Quarantine (invalid rows kept with error_reason)"
q demo4_quarantine_counts "SELECT 'payments' AS tbl, error_reason, COUNT(*) AS n FROM quarantine.payments GROUP BY 1, 2 UNION ALL SELECT 'orders', error_reason, COUNT(*) FROM quarantine.orders GROUP BY 1, 2 UNION ALL SELECT 'order_items', error_reason, COUNT(*) FROM quarantine.order_items GROUP BY 1, 2 ORDER BY 1, 3 DESC"
q demo4_quarantine_sample "SELECT order_id, payment_sequential, payment_value, error_reason, batch_id FROM quarantine.payments LIMIT 5"
QN=$(val "SELECT (SELECT COUNT(*) FROM quarantine.payments) + (SELECT COUNT(*) FROM quarantine.orders) + (SELECT COUNT(*) FROM quarantine.order_items)")
summary "Demo 4: quarantined rows (payments + orders + items) = $QN"
M=$(az storage blob list --account-name $LAKE -c metadata --prefix processing_metrics/batch_id=batch_002/ --auth-mode login --query "[-1].name" -o tsv)
az storage blob download --account-name $LAKE -c metadata -n "$M" -f "$EVID/batch_002_metrics.json" --auth-mode login -o none --only-show-errors \
  && python -c "
import json,sys; m=json.load(open(sys.argv[1]))
for t,v in m['tables'].items(): print(f\"  {t:12} read={v['rows_read']:>6} invalid={v['invalid_rows']:>5} duplicates={v['duplicate_rows']:>5} inserted={v['inserted']:>6} updated={v['updated']:>6}\")
print('  duration_seconds =', m['duration_seconds'])" "$EVID/batch_002_metrics.json"
pause

title "DEMO 4b - Malformed upload -> dead-letter queue, pipeline keeps running"
D0=$(dlq); echo "DLQ before: $D0"
python producer/uploader.py --malformed || die "Malformed upload failed"
t=0; until [[ $(dlq) -gt $D0 ]]; do
  (( t >= 300 )) && { echo "  DLQ did not grow within 5 min (counter can lag) - check Portal > $SBNS > bronze-events"; break; }
  echo "  $(date +%T) Service Bus retrying the poison message (3 deliveries) ..."; sleep 15; t=$((t+15))
done
D1=$(dlq); echo "DLQ after:  $D1" | tee "$EVID/demo4_dlq.txt"
summary "Demo 4: dead-letter count $D0 -> $D1 after the malformed upload"
pause

# ---------------------------------------------------------------------------
title "DEMO 3 - Idempotency: replay Batch 2"
TOT_SQL="SELECT (SELECT COUNT(*) FROM gold.fact_order_reconciliation) AS gold_rows, (SELECT SUM(paid_total) FROM gold.fact_order_reconciliation) AS gold_paid, (SELECT SUM(expected_total) FROM gold.fact_order_reconciliation) AS gold_expected, (SELECT COUNT(*) FROM silver.payments) AS silver_payments"
q demo3_before "$TOT_SQL"
ATT="attempt_$(date +%H%M%S)"
B=$(runs batch_002); python producer/uploader.py --batch 2 --replay --attempt "$ATT" || die "Replay upload failed"
wait_run batch_002 "$B"
q demo3_after "$TOT_SQL"
if diff <(grep -v '^--' "$EVID/demo3_before.txt" | sed '/^$/d') <(grep -v '^--' "$EVID/demo3_after.txt" | sed '/^$/d') > /dev/null; then
  summary "Demo 3: replay of Batch 2 ($ATT) -> row counts and totals IDENTICAL: $(sed -n 2p "$EVID/demo3_after.txt")"
  echo "  (this replay ran AFTER the poison message: the pipeline did not stall)"
else
  summary "Demo 3: totals CHANGED after replay - see demo3_before.txt / demo3_after.txt"
fi
pause

# ---------------------------------------------------------------------------
title "DEMO 5 - Partition pruning (bytes actually read from storage)"
q demo5_full  "SELECT COUNT(*) AS orders, SUM(paid_total) AS paid FROM gold.fact_order_reconciliation"
echo "  (waiting 65 s so the two queries fall in different minutes of the storage logs)"; sleep 65
q demo5_month "SELECT COUNT(*) AS orders, SUM(paid_total) AS paid FROM gold.fact_order_reconciliation WHERE purchase_year = $MONTH_Y AND purchase_month = $MONTH_M"
BF=$(bytes_of "$EVID/demo5_full.txt"); BM=$(bytes_of "$EVID/demo5_month.txt")
PCT=$(python -c "print(round(100*(1-$BM/$BF),1) if $BF else 'n/a')")
summary "Demo 5: all months read $BF bytes; $MONTH_Y-$MONTH_M read $BM bytes -> $PCT% fewer"

WS=$(az monitor log-analytics workspace show -g $RG -n $LAW --query customerId -o tsv)
KQL="StorageBlobLogs | where TimeGenerated > ago(30m) and AccountName == '$LAKE' | where OperationName in ('GetBlob','ReadFile') and Uri has 'fact_order_reconciliation' | summarize requests=count(), bytes_read=sum(ResponseBodySize), files=dcount(tostring(split(Uri,'?')[0])) by minute=bin(TimeGenerated, 1m) | order by minute asc"
echo "$KQL" > "$EVID/demo5_storage_logs.kql"
echo "-- Azure's own storage logs (arrive 2-5 min late; the last two minutes = the two queries above)"
for _ in 1 2 3 4; do
  sleep 60
  az monitor log-analytics query -w "$WS" --analytics-query "$KQL" -o table > "$EVID/demo5_storage_logs.txt" 2>&1
  if grep -q '[0-9]' "$EVID/demo5_storage_logs.txt"; then cat "$EVID/demo5_storage_logs.txt"; break; fi
  echo "  $(date +%T) logs not in yet ..."
done
echo "  Rerun later:  az monitor log-analytics query -w $WS --analytics-query \"\$(cat $EVID/demo5_storage_logs.kql)\" -o table"

title "SUMMARY (for slide 10) - saved in $EVID/summary.txt"
cat "$EVID/summary.txt"
