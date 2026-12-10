from __future__ import annotations

import json
import logging
import os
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

    trigger_mode = os.getenv("TRIGGER_MODE", "databricks").strip().lower()
    if trigger_mode == "fallback":
        return trigger_fallback_pipeline(parsed)
    if trigger_mode == "databricks":
        return trigger_databricks_job(parsed)

    raise ValueError(f"Unsupported TRIGGER_MODE: {trigger_mode}")


@app.service_bus_queue_trigger(
    arg_name="msg",
    queue_name="%SERVICE_BUS_QUEUE_NAME%",
    connection="SERVICE_BUS_CONNECTION",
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