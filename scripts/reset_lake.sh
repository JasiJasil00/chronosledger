#!/usr/bin/env bash
# =============================================================================
# ChronosLedger - reset the demo to an empty lake (keeps ALL infrastructure).
#
# Deletes the CONTENTS of bronze/, silver/, gold/, quarantine/, metadata/ and
# empties the Service Bus queue and its dead-letter queue.
# Containers, RBAC, Event Grid, Function, lifecycle rule: untouched (no terraform needed).
#
# Auth: bronze/ and metadata/ use your `az login` data roles. silver/, gold/ and
# quarantine/ are read-only for humans by design (least privilege), so for this
# operator-only reset the Azure CLI fetches the account key at runtime through
# your Owner role (--auth-mode key). The key is never printed or stored.
#
# Usage (repo root, venv active):  ./scripts/reset_lake.sh        (asks to type RESET)
#                                  ./scripts/reset_lake.sh --yes  (no prompt)
# =============================================================================
set -euo pipefail
LAKE="${LAKE:-chronoslakeemadm}"
SBNS="${SBNS:-sb-chronos-emadm}"; QUEUE="${QUEUE:-bronze-events}"
cd "$(dirname "$0")/.."

if [[ "${1:-}" != "--yes" ]]; then
  echo "This deletes ALL data in $LAKE (bronze, silver, gold, quarantine, metadata) and empties $QUEUE + DLQ."
  read -rp "Type RESET to continue: " ans
  [[ "$ans" == "RESET" ]] || { echo "Cancelled."; exit 1; }
fi

clear_fs() {  # clear_fs <container> <login|key>
  local fs=$1 auth=$2 n=0
  echo "== $fs/ (auth: $auth)"
  while IFS=$'\t' read -r name isdir; do
    [[ -z "$name" ]] && continue
    if [[ "${isdir,,}" == "true" ]]; then
      az storage fs directory delete -f "$fs" -n "$name" --account-name "$LAKE" --auth-mode "$auth" --yes --only-show-errors -o none
    else
      az storage fs file delete -f "$fs" -p "$name" --account-name "$LAKE" --auth-mode "$auth" --yes --only-show-errors -o none
    fi
    echo "  deleted $fs/$name"; n=$((n+1))
  done < <(az storage fs file list -f "$fs" --account-name "$LAKE" --auth-mode "$auth" --recursive false \
             --query "[].[name, to_string(isDirectory)]" -o tsv --only-show-errors)
  [[ $n -eq 0 ]] && echo "  (already empty)"
  return 0
}

clear_fs bronze login
clear_fs metadata login
clear_fs silver key
clear_fs gold key
clear_fs quarantine key

echo "== Service Bus"
python scripts/purge_queue.py --namespace "$SBNS" --queue "$QUEUE"

echo "== Check (every count should be 0)"
for fs in bronze silver gold quarantine metadata; do
  mode=login; [[ $fs == silver || $fs == gold || $fs == quarantine ]] && mode=key
  c=$(az storage fs file list -f "$fs" --account-name "$LAKE" --auth-mode "$mode" --recursive false --query "length(@)" -o tsv --only-show-errors)
  printf '  %-11s %s item(s)\n' "$fs" "$c"
done
az servicebus queue show -g chronosledger-rg --namespace-name "$SBNS" -n "$QUEUE" \
  --query "{active:countDetails.activeMessageCount, deadletter:countDetails.deadLetterMessageCount}" -o table
echo "Reset done. (Queue counts can lag ~1 min behind the purge.)"
