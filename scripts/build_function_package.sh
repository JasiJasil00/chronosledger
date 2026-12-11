#!/usr/bin/env bash
# Builds build/funcapp.zip: the Azure Function app (orchestrator + fallback pipeline + SQL endpoint).
# Usage (from repo root):  ./scripts/build_function_package.sh
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
OUT="$ROOT/build/funcapp"
rm -rf "$OUT" "$ROOT/build/funcapp.zip"
mkdir -p "$OUT/orchestration" "$OUT/processing"

cp "$ROOT"/orchestration/{__init__.py,function_app.py,event_parser.py} "$OUT/orchestration/"
cp "$ROOT"/processing/{schemas.py,validation.py,merge_utils.py,lake_io.py,pandas_pipeline.py,sql_serving.py} "$OUT/processing/"
touch "$OUT/processing/__init__.py"
cp "$ROOT/orchestration/host.json" "$ROOT/orchestration/requirements.txt" "$OUT/"
# The Functions host loads ./function_app.py and looks for the FunctionApp object named "app".
printf 'from orchestration.function_app import app  # noqa: F401\n' > "$OUT/function_app.py"

(cd "$OUT" && python3 -m zipfile -c ../funcapp.zip .)
echo "Built $ROOT/build/funcapp.zip"
python3 -m zipfile -l "$ROOT/build/funcapp.zip"
