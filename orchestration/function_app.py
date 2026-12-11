from __future__ import annotations

import json
import logging
import os
import threading
import time
from contextlib import contextmanager
from typing import Any

import azure.functions as func
import requests
from azure.identity import DefaultAzureCredential

from orchestration.event_parser import ParsedTriggerEvent, parse_event_grid_payload

logger = logging.getLogger("chronosledger.orchestrator")
app = func.FunctionApp()

DATABRICKS_AAD_RESOURCE_ID = "2ff814a6-3304-4ab8-85cb-cd0e6f879c1d/.default"


class MalformedBatchError(Exception):
    """Raised for malformed batch uploads so Service Bus routes the message to the DLQ."""


class InvalidEventPayloadError(Exception):
    """Raised when a Service Bus message body cannot be decoded into an Event Grid event."""


def _get_databricks_bearer_token() -> str:
    """Return explicit PAT if configured, otherwise acquire an Entra ID token via DefaultAzureCredential."""
    explicit_token = os.getenv("DATABRICKS_TOKEN", "").strip()
    if explicit_token:
        return explicit_token

    credential = DefaultAzureCredential()
    return credential.get_token(DATABRICKS_AAD_RESOURCE_ID).token


def build_pipeline_parameters(trigger: ParsedTriggerEvent) -> dict[str, str]:
    """Normalize ParsedTriggerEvent fields into string parameters for downstream jobs."""
    return {
        "event_id": trigger.event_id,
        "event_time": trigger.event_time,
        "run_type": trigger.run_type,
        "is_replay": "true" if trigger.run_type == "replay" else "false",
        "batch_id": trigger.batch_id or "",
        "attempt_slug": trigger.attempt_slug or "",
        "run_id": trigger.run_id or "",
        "base_dir": trigger.base_dir,
        "blob_path": trigger.blob_path,
        "blob_url": trigger.blob_url,
    }


def trigger_databricks_job(trigger: ParsedTriggerEvent) -> dict[str, Any]:
    """Trigger Member 3/4's Databricks workflow via Jobs REST API 2.1."""
    host = os.getenv("DATABRICKS_HOST", "").rstrip("/")
    job_id = os.getenv("DATABRICKS_JOB_ID", "").strip()

    if not host or not job_id:
        raise RuntimeError(
            "DATABRICKS_HOST and DATABRICKS_JOB_ID must be set when TRIGGER_MODE=databricks."
        )

    token = _get_databricks_bearer_token()
    url = f"{host}/api/2.1/jobs/run-now"
    payload = {
        "job_id": int(job_id),
        "job_parameters": build_pipeline_parameters(trigger),
    }

    response = requests.post(
        url,
        headers={
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
        },
        json=payload,
        timeout=15,
    )
    response.raise_for_status()
    result = response.json()
    logger.info(
        "Databricks job %s triggered for %s (run_id=%s)",
        job_id,
        trigger.base_dir,
        result.get("run_id"),
    )
    return {"dispatcher": "databricks", "status": "triggered", "response": result}


def trigger_fallback_pipeline(trigger: ParsedTriggerEvent) -> dict[str, Any]:
    """
    Fallback dispatcher when Databricks workspace/job is not yet provisioned.
    Optionally forwards to FALLBACK_WEBHOOK_URL if configured, otherwise records a structured handoff log.
    """
    params = build_pipeline_parameters(trigger)
    fallback_url = os.getenv("FALLBACK_WEBHOOK_URL", "").strip()

    if fallback_url:
        response = requests.post(fallback_url, json=params, timeout=15)
        response.raise_for_status()
        logger.info("Fallback webhook triggered for %s", trigger.base_dir)
        return {"dispatcher": "fallback_webhook", "status": "triggered", "params": params}

    logger.info("Fallback dry-trigger executed for %s: %s", trigger.base_dir, json.dumps(params))
    return {"dispatcher": "fallback_log", "status": "logged", "params": params}


@contextmanager
def pipeline_lock():
    """
    Serialise batch processing (Flex can run several instances): hold a 60 s blob lease
    on metadata/locks/pipeline.lock, renewed every 30 s while the batch runs.
    Local test mode (LAKE_LOCAL_ROOT) needs no lock.
    """
    account = os.getenv("LAKE_ACCOUNT_NAME", "").strip()
    if os.getenv("LAKE_LOCAL_ROOT") or not account:
        yield
        return

    from azure.core.exceptions import HttpResponseError, ResourceExistsError
    from azure.storage.filedatalake import DataLakeLeaseClient, DataLakeServiceClient

    service = DataLakeServiceClient(f"https://{account}.dfs.core.windows.net", credential=DefaultAzureCredential())
    lock_file = service.get_file_client("metadata", "locks/pipeline.lock")
    if not lock_file.exists():
        try:
            # create_file() makes an empty file. upload_data(overwrite=False) cannot
            # create a NEW file on ADLS (it only appends), which returned 404 PathNotFound.
            lock_file.create_file()
        except (ResourceExistsError, HttpResponseError):
            pass  # another instance created it first, or already holds a lease on it
    lease = DataLakeLeaseClient(lock_file)
    deadline = time.time() + 240
    while True:
        try:
            lease.acquire(lease_duration=60)
            break
        except HttpResponseError:
            if time.time() > deadline:
                raise
            logger.info("Pipeline lock busy; waiting 5 s")
            time.sleep(5)

    stop = threading.Event()

    def _renew():
        while not stop.wait(30):
            try:
                lease.renew()
            except Exception as exc:  # pragma: no cover - logged, processing continues
                logger.warning("Lease renew failed: %s", exc)

    threading.Thread(target=_renew, daemon=True).start()
    try:
        yield
    finally:
        stop.set()
        try:
            lease.release()
        except Exception as exc:  # pragma: no cover
            logger.warning("Lease release failed: %s", exc)


def trigger_functions_pipeline(trigger: ParsedTriggerEvent) -> dict[str, Any]:
    """Azure-native fallback: run Bronze->Silver->Gold in this Function (Pandas/PyArrow)."""
    from processing.lake_io import Lake
    from processing.pandas_pipeline import run_batch

    attempt = trigger.attempt_slug or "original"
    attempt = f"{attempt}_{(trigger.event_time or '').replace(':', '').replace('-', '')[:15] or 'manual'}"
    with pipeline_lock():
        metrics = run_batch(Lake.from_env(), trigger.base_dir, trigger.batch_id, attempt)
    logger.info("PIPELINE_METRICS %s", json.dumps(metrics, default=str))
    return {"dispatcher": "functions", "status": "succeeded", "metrics": metrics}


def coordinate_batch_event(raw_event: dict[str, Any]) -> dict[str, Any]:
    """
    Core batch coordinator:
    1. Validates Event Grid schema via parse_event_grid_payload.
    2. Routes 'malformed' runs to DLQ by raising MalformedBatchError.
    3. Dispatches 'standard' and 'replay' runs to Databricks or Fallback.
    """
    parsed = parse_event_grid_payload(raw_event)
    if parsed is None:
        logger.info(
            "Ignoring non-manifest or ineligible event: subject=%s",
            raw_event.get("subject"),
        )
        return {"status": "ignored"}

    if parsed.run_type == "malformed":
        logger.error(
            "Malformed batch detected (run_id=%s, path=%s). Routing message to Service Bus DLQ.",
            parsed.run_id,
            parsed.blob_path,
        )
        raise MalformedBatchError(
            f"Quarantined malformed batch upload at {parsed.blob_path} (run_id={parsed.run_id})"
        )

    default_mode = "functions" if os.getenv("PROCESSING_ENGINE", "").strip().lower() == "functions" else "databricks"
    trigger_mode = (os.getenv("TRIGGER_MODE") or default_mode).strip().lower()
    if trigger_mode == "functions":
        return trigger_functions_pipeline(parsed)
    if trigger_mode == "fallback":
        return trigger_fallback_pipeline(parsed)
    if trigger_mode == "databricks":
        return trigger_databricks_job(parsed)

    raise ValueError(f"Unsupported TRIGGER_MODE: {trigger_mode}")


@app.service_bus_queue_trigger(
    arg_name="msg",
    queue_name="%SERVICEBUS_QUEUE_NAME%",   # app setting set by Terraform (bronze-events)
    connection="ServiceBusConnection",      # identity-based: ServiceBusConnection__* app settings, no secret
)
def process_bronze_manifest(msg: func.ServiceBusMessage) -> None:
    """Azure Functions Service Bus Queue trigger entry point."""
    raw_body = msg.get_body().decode("utf-8")
    try:
        payload = json.loads(raw_body)
    except json.JSONDecodeError as exc:
        logger.error("Corrupt JSON in Service Bus message %s: %s", msg.message_id, exc)
        raise InvalidEventPayloadError("Invalid JSON payload in Service Bus message") from exc

    # Event Grid may deliver either a single event object or a 1-element list
    events = payload if isinstance(payload, list) else [payload]

    for event in events:
        if not isinstance(event, dict):
            raise InvalidEventPayloadError(f"Expected dict event item, got {type(event).__name__}")
        coordinate_batch_event(event)


@app.route(route="sql", methods=["GET", "POST"], auth_level=func.AuthLevel.FUNCTION)
def sql_endpoint(req: func.HttpRequest) -> func.HttpResponse:
    """
    Cloud SQL serving (fallback architecture): DuckDB over the Gold/Silver Parquet in ADLS.
    GET  /api/sql?q=SELECT ...      or      POST /api/sql  {"query": "SELECT ..."}
    Response includes bytes_read_from_storage for the query (partition-pruning evidence).
    """
    from processing.sql_serving import run_sql

    query = req.params.get("q")
    if not query:
        try:
            query = (req.get_json() or {}).get("query")
        except ValueError:
            query = None
    if not query:
        return func.HttpResponse(json.dumps({"error": "pass ?q=<SQL> or a JSON body {\"query\": \"...\"}"}),
                                 status_code=400, mimetype="application/json")
    try:
        result = run_sql(query)
        logger.info("SQL_QUERY bytes=%s files=%s ms=%s q=%s", result["bytes_read_from_storage"],
                    result["files_read"], result["elapsed_ms"], query)
        return func.HttpResponse(json.dumps(result, default=str), mimetype="application/json")
    except ValueError as exc:
        return func.HttpResponse(json.dumps({"error": str(exc)}), status_code=400, mimetype="application/json")
    except Exception as exc:  # surface SQL errors to the analyst
        logger.exception("SQL query failed")
        return func.HttpResponse(json.dumps({"error": f"{type(exc).__name__}: {exc}"}), status_code=400,
                                 mimetype="application/json")
