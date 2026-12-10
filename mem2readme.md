## Data Producer & Event Orchestration (Member 2)

### Architecture Overview

```text
producer/batch_generator.py
        │
        ▼
producer/uploader.py (ADLS Gen2 via DefaultAzureCredential)
  1. Upload data CSVs first
  2. Upload manifest.json strictly last
        │
        ▼ (Microsoft.Storage.BlobCreated | prefix: bronze/ | suffix: /manifest.json)
Azure Event Grid System Topic
        │
        ▼
Azure Service Bus Queue (%SERVICE_BUS_QUEUE_NAME%)
        │
        ├── Valid manifest   ──► orchestration/function_app.py ──► Databricks Jobs 2.1 API (or fallback mode)
        └── Malformed batch  ──► MalformedBatchError            ──► Service Bus $DeadLetterQueue
```

### Repository Layout (Member 2)

- `producer/batch_generator.py` — Deterministic generator for `data/generated/batch_001/` and `batch_002/` with `manifest.json`.
- `producer/uploader.py` — ADLS Gen2 uploader (`azure-storage-file-datalake` + `DefaultAzureCredential`, zero hardcoded keys) supporting `--batch 1`, `--batch 2`, `--batch 2 --replay [--attempt ...]`, `--malformed`, and `--dry-run`.
- `orchestration/function_app.py` — Azure Functions Python v2 Service Bus queue trigger coordinating batch validation, Databricks Jobs 2.1 execution (`TRIGGER_MODE=live|fallback`), and DLQ routing.
- `orchestration/event_parser.py` & `orchestration/simulate_event.py` — Event Grid envelope parser and local event simulator.
- `orchestration/event_grid_subscription.json` — Event Grid filter definition (`FlushWithClose` / `PutBlob` on `bronze/**/manifest.json`).
- `scripts/run_e2e_demo.sh` — End-to-end demo runner executing Batch 1, Batch 2, Replay, and Malformed/DLQ in sequence.
- `tests/` — Unit and integration test suite (`test_batch_generator.py`, `test_uploader.py`, `test_event_parser.py`, `test_function_app.py`).

### Storage & Trigger Contract

| Scenario | ADLS Gen2 Blob Path | Manifest Flag | Orchestration Outcome |
| :--- | :--- | :--- | :--- |
| **Standard Batch 1** | `bronze/batch_001/<file>` | `is_replay: false` | Triggers Databricks Job run |
| **Standard Batch 2** | `bronze/batch_002/<file>` | `is_replay: false` | Triggers Databricks Job run |
| **Idempotent Replay** | `bronze/batch_002/replays/<attempt_slug>/<file>` | `is_replay: true` | Triggers Databricks Job run with replay metadata |
| **Malformed Batch** | `bronze/malformed/<run_id>/malformed.csv` + `manifest.json` | Invalid schema / payload | Raises `MalformedBatchError` and routes to `$DeadLetterQueue` |

> **Ordering Guarantee:** `producer/uploader.py` always flushes all CSV files before uploading `manifest.json` so Event Grid never fires while data files are still in flight.

### Local Setup & Verification

```bash
python3.13 -m venv .venv
source .venv/bin/activate
pip install -r producer/requirements.txt -r orchestration/requirements.txt pytest

# Run full unit & orchestration test suite
python -m pytest -v

# Execute end-to-end dry run (Batch 1 -> Batch 2 -> Replay -> Malformed/DLQ)
./scripts/run_e2e_demo.sh --dry-run

# Execute live run against Azure (requires az login + producer/.env)
./scripts/run_e2e_demo.sh --live
```

### Function App Configuration

| App Setting | Description | Example |
| :--- | :--- | :--- |
| `SERVICE_BUS_CONNECTION` | Azure Service Bus namespace connection string | `Endpoint=sb://...` |
| `SERVICE_BUS_QUEUE_NAME` | Target Service Bus queue name | `bronze-manifest-events` |
| `TRIGGER_MODE` | `live` to call Databricks Jobs 2.1 API, `fallback` for local/offline logging | `live` |
| `DATABRICKS_HOST` | Databricks workspace URL | `https://adb-xxxx.azuredatabricks.net` |
| `DATABRICKS_JOB_ID` | Target Databricks workflow job ID | `123456789012345` |