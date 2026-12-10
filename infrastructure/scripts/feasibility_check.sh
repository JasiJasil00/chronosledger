#!/usr/bin/env bash
# =============================================================================
# ChronosLedger - Azure for Students feasibility check (Member 1, minute 0-15)
#
# READ-ONLY by default. It lists facts about your subscription; it creates
# nothing and costs nothing. With --register it also registers the resource
# providers we need (free, reversible, needs Owner/Contributor).
#
# Usage:
#   ./feasibility_check.sh                           # auto-detect allowed regions
#   ./feasibility_check.sh centralindia southindia   # check specific regions
#   ./feasibility_check.sh --register centralindia   # also register providers
#
# Output is printed AND saved to feasibility_report_<timestamp>.txt.
# =============================================================================
set -uo pipefail

REGISTER=0
REGIONS_ARG=()
for a in "$@"; do
  case "$a" in
    --register) REGISTER=1 ;;
    -h|--help) sed -n '2,15p' "$0"; exit 0 ;;
    *) REGIONS_ARG+=("$a") ;;
  esac
done

REPORT="feasibility_report_$(date +%Y%m%d_%H%M%S).txt"
exec > >(tee "$REPORT") 2>&1

hr()   { printf '\n%s\n%s\n' "== $* " "------------------------------------------------------------"; }
ok()   { printf '  [OK]    %s\n' "$*"; }
warn() { printf '  [WARN]  %s\n' "$*"; }
bad()  { printf '  [BLOCK] %s\n' "$*"; }
info() { printf '          %s\n' "$*"; }
norm() { echo "$1" | tr '[:upper:]' '[:lower:]' | tr -d ' '; }   # "Central India" -> centralindia

command -v az >/dev/null 2>&1 || { echo "Azure CLI (az) not found."; exit 1; }

# -----------------------------------------------------------------------------
hr "0. Azure CLI and login"
az version --query '"azure-cli"' -o tsv 2>/dev/null | sed 's/^/  az version: /'
if ! az account show >/dev/null 2>&1; then
  bad "Not logged in. Run: az login   (then re-run this script)"; exit 1
fi
SUB_ID=$(az account show --query id -o tsv)
SUB_NAME=$(az account show --query name -o tsv)
TENANT_ID=$(az account show --query tenantId -o tsv)
USER_NAME=$(az account show --query user.name -o tsv)
ok "Logged in as $USER_NAME"
info "Subscription: $SUB_NAME ($SUB_ID)"
info "Tenant:       $TENANT_ID"

# -----------------------------------------------------------------------------
hr "1. Subscription offer, state and spending limit"
read -r STATE QUOTA_ID SPEND < <(az rest --method get \
  --url "https://management.azure.com/subscriptions/${SUB_ID}?api-version=2022-12-01" \
  --query "[state, subscriptionPolicies.quotaId, subscriptionPolicies.spendingLimit]" -o tsv 2>/dev/null)
info "state=$STATE  quotaId=$QUOTA_ID  spendingLimit=$SPEND"
[[ "$STATE" == "Enabled" ]] && ok "Subscription is Enabled" || bad "Subscription state is '$STATE' (must be Enabled)"
case "$QUOTA_ID" in
  *Student*) ok "Offer looks like Azure for Students ($QUOTA_ID)";;
  *)         warn "quotaId '$QUOTA_ID' does not look like Azure for Students - check you picked the right subscription";;
esac
[[ "$SPEND" == "On" ]] && ok "Spending limit is ON (credits cannot overrun into a card)" \
                       || warn "Spending limit is '$SPEND' - do NOT leave resources running; agree a budget first"

# -----------------------------------------------------------------------------
hr "2. Credits and month-to-date cost"
info "Remaining student credit: check manually in Portal -> search 'Education' -> Overview,"
info "or https://www.microsoftazuresponsorships.com/Balance"
MTD=$(az rest --method post \
  --url "https://management.azure.com/subscriptions/${SUB_ID}/providers/Microsoft.CostManagement/query?api-version=2023-03-01" \
  --body '{"type":"ActualCost","timeframe":"MonthToDate","dataset":{"granularity":"None","aggregation":{"totalCost":{"name":"Cost","function":"Sum"}}}}' \
  --query "properties.rows[0]" -o tsv 2>/dev/null | tr '\t' ' ')
if [[ -n "$MTD" ]]; then ok "Month-to-date actual cost (cost, currency): $MTD"
else warn "Cost Management query not available for this offer/role - use the portal Cost analysis blade"; fi

# -----------------------------------------------------------------------------
hr "3. Your permissions (RBAC) on the subscription"
OID=$(az ad signed-in-user show --query id -o tsv 2>/dev/null || true)
if [[ -z "$OID" ]]; then
  warn "Could not read your Entra object ID (guest account or restricted tenant)."
  ROLES=$(az role assignment list --assignee "$USER_NAME" --all --include-inherited --query "[].roleDefinitionName" -o tsv 2>/dev/null | sort -u)
else
  info "Your object ID: $OID  (Terraform uses this to grant you data access)"
  ROLES=$(az role assignment list --assignee "$OID" --all --include-inherited --query "[].roleDefinitionName" -o tsv 2>/dev/null | sort -u)
fi
info "Roles found: $(echo $ROLES)"
if echo "$ROLES" | grep -qx "Owner"; then
  ok "Owner -> can create resources AND role assignments (needed for Managed Identity RBAC)"
elif echo "$ROLES" | grep -qx "User Access Administrator" && echo "$ROLES" | grep -qx "Contributor"; then
  ok "Contributor + User Access Administrator -> sufficient"
elif echo "$ROLES" | grep -qx "Contributor"; then
  bad "Contributor only -> you can create resources but NOT role assignments."
else
  bad "No Owner/Contributor found."
fi
if az rest --method get --url 'https://graph.microsoft.com/v1.0/users?$top=1&$select=id' --query "value[0].id" -o tsv >/dev/null 2>&1; then ok "Directory read works"
else warn "Directory read blocked - teammates must send you their object IDs"; fi

# -----------------------------------------------------------------------------
hr "4. Allowed regions (Azure Policy)"
ALLOWED=$(az policy assignment list --disable-scope-strict-match \
  --query "[].parameters.listOfAllowedLocations.value[]" -o tsv 2>/dev/null | tr '[:upper:]' '[:lower:]' | sort -u)
if [[ -n "$ALLOWED" ]]; then
  ok "Region-restriction policy found. Allowed regions:"; for r in $ALLOWED; do info "- $r"; done
else
  warn "No 'allowed locations' policy visible from the CLI. Confirm in Portal -> Policy -> Assignments."
fi

if (( ${#REGIONS_ARG[@]} > 0 )); then
  CANDIDATES="${REGIONS_ARG[*]}"
elif [[ -n "$ALLOWED" ]]; then
  CANDIDATES="$ALLOWED"
else
  CANDIDATES="centralindia southindia southeastasia eastasia koreacentral japaneast uaenorth"
fi
info "Regions to evaluate: $(echo $CANDIDATES)"

# -----------------------------------------------------------------------------
hr "5. Resource providers"
NEEDED="Microsoft.Storage Microsoft.EventGrid Microsoft.ServiceBus Microsoft.Web Microsoft.Insights Microsoft.OperationalInsights Microsoft.ManagedIdentity Microsoft.Databricks Microsoft.Synapse Microsoft.Sql Microsoft.Network Microsoft.Compute Microsoft.CostManagement Microsoft.PolicyInsights"
for p in $NEEDED; do
  st=$(az provider show --namespace "$p" --query registrationState -o tsv 2>/dev/null || echo "Unknown")
  if [[ "$st" == "Registered" ]]; then ok "$p: Registered"
  elif (( REGISTER )); then
    az provider register --namespace "$p" >/dev/null 2>&1 && warn "$p: was '$st' -> registration requested (takes 1-5 min)" \
                                                          || bad "$p: registration FAILED (policy or permission)"
  else warn "$p: $st  (re-run with --register)"; fi
done

# -----------------------------------------------------------------------------
hr "6. Service availability per region"
FLEX=$(az functionapp list-flexconsumption-locations --query "[].name" -o tsv 2>/dev/null | tr '[:upper:]' '[:lower:]' | tr -d ' ')
DBX=$(az provider show -n Microsoft.Databricks --query "resourceTypes[?resourceType=='workspaces'].locations[]" -o tsv 2>/dev/null | while read -r l; do norm "$l"; done)
SYN=$(az provider show -n Microsoft.Synapse    --query "resourceTypes[?resourceType=='workspaces'].locations[]" -o tsv 2>/dev/null | while read -r l; do norm "$l"; done)
SBUS=$(az provider show -n Microsoft.ServiceBus --query "resourceTypes[?resourceType=='namespaces'].locations[]" -o tsv 2>/dev/null | while read -r l; do norm "$l"; done)
EG=$(az provider show -n Microsoft.EventGrid --query "resourceTypes[?resourceType=='systemTopics'].locations[]" -o tsv 2>/dev/null | while read -r l; do norm "$l"; done)
has() { echo "$2" | grep -qx "$1"; }

family_of() {
  case "$1" in
    Standard_DS3_v2)  echo standardDSv2Family ;;
    Standard_D4ds_v5) echo standardDDSv5Family ;;
    Standard_D4s_v5)  echo standardDSv5Family ;;
    Standard_D4s_v3)  echo standardDSv3Family ;;
    Standard_F4s_v2)  echo standardFSv2Family ;;
    Standard_E4ds_v4) echo standardEDSv4Family ;;
  esac
}
NODE_SKUS="Standard_DS3_v2 Standard_D4ds_v5 Standard_D4s_v5 Standard_D4s_v3 Standard_F4s_v2 Standard_E4ds_v4"
SKU_FILTER="[?contains(['Standard_DS3_v2','Standard_D4ds_v5','Standard_D4s_v5','Standard_D4s_v3','Standard_F4s_v2','Standard_E4ds_v4'], name)].name"

SUMMARY=""
for R in $CANDIDATES; do
  R=$(norm "$R")
  echo; echo "  ---- Region: $R ----"
  allowed_ok=1; [[ -n "$ALLOWED" ]] && ! has "$R" "$ALLOWED" && allowed_ok=0
  (( allowed_ok )) && ok "Allowed by policy" || bad "NOT in allowed-locations policy"
  has "$R" "$SBUS" && ok "Service Bus available" || bad "Service Bus not offered here"
  has "$R" "$EG"   && ok "Event Grid system topics available" || bad "Event Grid not offered here"
  flex_ok=0; has "$R" "$FLEX" && { flex_ok=1; ok "Functions Flex Consumption available"; } \
                             || warn "No Flex Consumption here -> function_plan=\"consumption\""
  dbx_ok=0; has "$R" "$DBX" && { dbx_ok=1; ok "Databricks available"; } || warn "Databricks not offered here"
  has "$R" "$SYN" && ok "Synapse available (fallback SQL serving)" || warn "Synapse not offered here"

  USAGE=$(az vm list-usage -l "$R" --query "[].[name.value,currentValue,limit]" -o tsv 2>/dev/null)
  usage_of() { echo "$USAGE" | awk -v k="$1" '$1==k {print $2, $3; exit}'; }
  TOTAL=$(usage_of cores)
  T_USED=$(echo "$TOTAL" | awk '{print $1}'); T_LIM=$(echo "$TOTAL" | awk '{print $2}')
  T_FREE=$(( ${T_LIM:-0} - ${T_USED:-0} ))
  info "Total Regional vCPUs: used ${T_USED:-?} / limit ${T_LIM:-?}  -> free $T_FREE"
  E8=$(usage_of standardEDSv4Family | awk '{print $2}')
  info "EDSv4 family limit: ${E8:-?}  (classic SQL Warehouse 2X-Small needs 16 vCPU of E8ds_v4)"
  PIP=$(az network list-usages -l "$R" --query "[?name.value=='PublicIPAddresses'].[currentValue,limit]" -o tsv 2>/dev/null | head -1 | tr '\t' '/')
  info "Public IP addresses: used/limit = ${PIP:-?}"

  AVAIL=$(az vm list-skus -l "$R" --resource-type virtualMachines --query "$SKU_FILTER" -o tsv 2>/dev/null)
  best=""
  for s in $NODE_SKUS; do
    fam=$(family_of "$s")
    flim=$(usage_of "$fam")
    fused=$(echo "$flim" | awk '{print $1}'); flimit=$(echo "$flim" | awk '{print $2}')
    if echo "$AVAIL" | grep -qx "$s"; then
      ffree=$(( ${flimit:-0} - ${fused:-0} ))
      if (( ffree >= 4 && T_FREE >= 4 )); then ok "$s offered; $fam free=$ffree -> single-node cluster can fit"; [[ -z "$best" ]] && best="$s"
      else warn "$s offered but quota too low ($fam free=$ffree, regional free=$T_FREE)"; fi
    else
      info "$s not offered to this subscription in $R"
    fi
  done

  verdict="FALLBACK-ONLY"
  if (( allowed_ok && flex_ok )); then
    if (( dbx_ok )) && [[ -n "$best" ]]; then verdict="DATABRICKS-POSSIBLE (node: $best)"; else verdict="FUNCTIONS+SYNAPSE"; fi
  elif (( allowed_ok )); then verdict="NEEDS-LEGACY-CONSUMPTION"; fi
  (( allowed_ok )) || verdict="NOT-ALLOWED"
  SUMMARY+=$(printf '\n  %-16s %s' "$R" "$verdict")
done

# -----------------------------------------------------------------------------
hr "7. Things already running (they burn credits)"
az group list --query "[].{name:name, location:location}" -o table 2>/dev/null | sed 's/^/  /'
az resource list --resource-type Microsoft.Databricks/workspaces --query "[].{name:name, rg:resourceGroup}" -o table 2>/dev/null | sed 's/^/  /'

# -----------------------------------------------------------------------------
hr "8. SUMMARY"
echo "$SUMMARY"
cat <<'EOF'

  DATABRICKS-POSSIBLE -> a 4-vCPU single-node cluster fits; still prove it after deploy.
  FUNCTIONS+SYNAPSE   -> use the fallback (Functions + Pandas + Synapse serverless SQL).
  NEEDS-LEGACY-...    -> set function_plan="consumption".
  NOT-ALLOWED         -> student policy blocks this region.
  Classic Databricks SQL Warehouse needs 16 vCPU -> impossible on student quota;
  only a SERVERLESS warehouse could work, otherwise Synapse serverless SQL.
EOF
echo; echo "Report saved to: $REPORT"
