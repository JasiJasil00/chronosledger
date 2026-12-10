#!/usr/bin/env bash
# ChronosLedger - post-deploy verification (Member 1 acceptance criteria / Demo 1)
# Run from infrastructure/:  ./scripts/verify_deployment.sh [--smoke]
set -uo pipefail
SMOKE=0; [[ "${1:-}" == "--smoke" ]] && SMOKE=1
ok()   { printf '  [OK]   %s\n' "$*"; }
bad()  { printf '  [FAIL] %s\n' "$*"; FAILS=$((FAILS+1)); }
info() { printf '         %s\n' "$*"; }
hr()   { printf '\n== %s\n' "$*"; }
FAILS=0

PY=$(command -v python3 || command -v python)
CFG=$(terraform output -json shared_config 2>/dev/null) || { echo "Run this from infrastructure/ after terraform apply"; exit 1; }
get() { echo "$CFG" | "$PY" -c "import json,sys; v=json.load(sys.stdin).get('$1'); print('' if v is None else v)"; }

RG=$(get resource_group); LAKE=$(get lake_account_name); SBNS_FQDN=$(get servicebus_namespace_fqdn)
SBNS=${SBNS_FQDN%%.*}; QUEUE=$(get servicebus_queue); FUNC=$(get function_app_name)
UAMI_PID=$(get function_identity_principal_id)

hr "1. Resources in $RG"
az resource list -g "$RG" --query "[].{type:type, name:name}" -o table | sed 's/^/  /'

hr "2. Storage (ADLS Gen2, containers, lifecycle)"
HNS=$(az storage account show -g "$RG" -n "$LAKE" --query isHnsEnabled -o tsv)
[[ "$HNS" == "true" ]] && ok "$LAKE has hierarchical namespace (ADLS Gen2)" || bad "HNS not enabled on $LAKE"
CONTAINERS=$(az storage container list --account-name "$LAKE" --auth-mode login --query "[].name" -o tsv 2>/dev/null | tr '\n' ' ')
for c in bronze silver gold quarantine metadata; do
  [[ " $CONTAINERS " == *" $c "* ]] && ok "container $c" || bad "container $c missing (or your data role has not propagated yet - wait 5 min)"
done
LC=$(az storage account management-policy show -g "$RG" --account-name "$LAKE" \
     --query "policy.rules[0].{prefix:definition.filters.prefixMatch[0], days:definition.actions.baseBlob.delete.daysAfterModificationGreaterThan}" -o tsv 2>/dev/null)
[[ -n "$LC" ]] && ok "lifecycle rule: prefix/days = $LC" || bad "no lifecycle policy found"

hr "3. Messaging (Service Bus queue + DLQ, Event Grid subscription)"
az servicebus queue show -g "$RG" --namespace-name "$SBNS" -n "$QUEUE" \
  --query "{maxDelivery:maxDeliveryCount, lock:lockDuration, active:countDetails.activeMessageCount, deadLetter:countDetails.deadLetterMessageCount}" -o table | sed 's/^/  /' \
  && ok "queue $QUEUE exists" || bad "queue $QUEUE not found"
LOCAL_AUTH=$(az servicebus namespace show -g "$RG" -n "$SBNS" --query disableLocalAuth -o tsv)
[[ "$LOCAL_AUTH" == "true" ]] && ok "Service Bus SAS keys disabled (Entra ID only)" || bad "Service Bus local auth still enabled"
az eventgrid system-topic event-subscription list -g "$RG" --system-topic-name "$(get eventgrid_system_topic)" \
  --query "[].{name:name, state:provisioningState, subjectBeginsWith:filter.subjectBeginsWith}" -o table | sed 's/^/  /'

hr "4. Function App and identity"
az functionapp show -g "$RG" -n "$FUNC" --query "{name:name, state:state, identity:identity.type}" -o table 2>/dev/null | sed 's/^/  /' \
  && ok "function app $FUNC exists" || bad "function app $FUNC not found"
info "Role assignments of the Function's managed identity:"
az role assignment list --assignee "$UAMI_PID" --all --query "[].{role:roleDefinitionName, scope:scope}" -o table | sed 's/^/  /'

if (( SMOKE )); then
  hr "5. Smoke test: Bronze upload -> Event Grid -> Service Bus"
  BEFORE=$(az servicebus queue show -g "$RG" --namespace-name "$SBNS" -n "$QUEUE" --query "countDetails.activeMessageCount" -o tsv)
  BLOB="_smoketest/$(date +%Y%m%d%H%M%S)/ping.csv"
  az storage blob upload --account-name "$LAKE" --container-name bronze --name "$BLOB" \
     --data $'col_a,col_b\n1,2\n' --auth-mode login --only-show-errors >/dev/null \
     && ok "uploaded bronze/$BLOB with your Entra identity (no keys)" || bad "upload failed (data role propagation can take ~5 min)"
  info "waiting up to 60 s for the event..."
  NOW=$BEFORE
  for _ in $(seq 1 12); do
    sleep 5
    NOW=$(az servicebus queue show -g "$RG" --namespace-name "$SBNS" -n "$QUEUE" --query "countDetails.activeMessageCount" -o tsv)
    (( NOW > BEFORE )) && break
  done
  if (( NOW > BEFORE )); then ok "queue active messages $BEFORE -> $NOW : Event Grid delivered the BlobCreated event"
  else bad "no new message (if the Function is already deployed it may have consumed it - check its logs)"; fi
fi

hr "6. Secret scan of the repository (Demo 1: zero hardcoded secrets)"
REPO_ROOT=$(git rev-parse --show-toplevel 2>/dev/null || echo "..")
PATTERN='AccountKey=[A-Za-z0-9+/=]{20,}|SharedAccessKey=|dapi[0-9a-f]{32}|-----BEGIN [A-Z ]*PRIVATE KEY|InstrumentationKey=[0-9a-f-]{36}|client_secret\s*=\s*"[^"]+"'
HITS=$(git -C "$REPO_ROOT" grep -nIE "$PATTERN" -- . ':!*.example' 2>/dev/null || true)
TRACKED=$(git -C "$REPO_ROOT" ls-files | grep -E '\.tfstate|\.tfvars$|local\.settings\.json$|\.env$' || true)
[[ -z "$HITS" ]] && ok "no secret-looking strings in tracked files" || { bad "possible secrets:"; echo "$HITS" | sed 's/^/    /'; }
[[ -z "$TRACKED" ]] && ok "no state/tfvars/local.settings/.env files tracked by git" || { bad "sensitive files tracked:"; echo "$TRACKED" | sed 's/^/    /'; }

echo; (( FAILS == 0 )) && echo "ALL CHECKS PASSED" || echo "$FAILS CHECK(S) FAILED"
exit $FAILS
