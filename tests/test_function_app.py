from __future__ import annotations

import json
from unittest.mock import MagicMock, patch

import pytest

from orchestration.function_app import (
    InvalidEventPayloadError,
    MalformedBatchError,
    process_bronze_manifest,
)
from orchestration.simulate_event import build_mock_event


def _make_sb_message(payload: object, message_id: str = "msg-001") -> MagicMock:
    msg = MagicMock()
    msg.message_id = message_id
    raw = payload if isinstance(payload, str) else json.dumps(payload)
    msg.get_body.return_value = raw.encode("utf-8")
    return msg


def test_standard_batch_triggers_databricks(monkeypatch):
    monkeypatch.setenv("TRIGGER_MODE", "databricks")
    monkeypatch.setenv("DATABRICKS_HOST", "https://adb-12345.azuredatabricks.net")
    monkeypatch.setenv("DATABRICKS_JOB_ID", "42")
    monkeypatch.setenv("DATABRICKS_TOKEN", "dapi-test-token")

    event = build_mock_event("batch_001/manifest.json")
    msg = _make_sb_message(event)

    mock_resp = MagicMock()
    mock_resp.json.return_value = {"run_id": 9001}
    mock_resp.raise_for_status.return_value = None

    with patch("orchestration.function_app.requests.post", return_value=mock_resp) as mock_post:
        process_bronze_manifest(msg)

    mock_post.assert_called_once()
    call_kwargs = mock_post.call_args.kwargs
    assert mock_post.call_args.args[0] == "https://adb-12345.azuredatabricks.net/api/2.1/jobs/run-now"
    assert call_kwargs["json"]["job_id"] == 42
    assert call_kwargs["json"]["job_parameters"]["run_type"] == "standard"
    assert call_kwargs["json"]["job_parameters"]["batch_id"] == "batch_001"
    assert call_kwargs["json"]["job_parameters"]["is_replay"] == "false"


def test_replay_batch_triggers_databricks_with_replay_flag(monkeypatch):
    monkeypatch.setenv("TRIGGER_MODE", "databricks")
    monkeypatch.setenv("DATABRICKS_HOST", "https://adb-12345.azuredatabricks.net")
    monkeypatch.setenv("DATABRICKS_JOB_ID", "42")
    monkeypatch.setenv("DATABRICKS_TOKEN", "dapi-test-token")

    event = build_mock_event("batch_002/replays/attempt_02/manifest.json")
    msg = _make_sb_message(event)

    mock_resp = MagicMock()
    mock_resp.json.return_value = {"run_id": 9002}
    mock_resp.raise_for_status.return_value = None

    with patch("orchestration.function_app.requests.post", return_value=mock_resp) as mock_post:
        process_bronze_manifest(msg)

    params = mock_post.call_args.kwargs["json"]["job_parameters"]
    assert params["run_type"] == "replay"
    assert params["batch_id"] == "batch_002"
    assert params["attempt_slug"] == "attempt_02"
    assert params["is_replay"] == "true"
    assert params["base_dir"] == "bronze/batch_002/replays/attempt_02"


def test_fallback_mode_skips_databricks(monkeypatch):
    monkeypatch.setenv("TRIGGER_MODE", "fallback")
    monkeypatch.delenv("FALLBACK_WEBHOOK_URL", raising=False)

    event = build_mock_event("batch_001/manifest.json")
    msg = _make_sb_message(event)

    with patch("orchestration.function_app.requests.post") as mock_post:
        process_bronze_manifest(msg)
        mock_post.assert_not_called()


def test_malformed_batch_routes_to_dlq(monkeypatch):
    monkeypatch.setenv("TRIGGER_MODE", "databricks")
    event = build_mock_event("malformed/run_bad_01/manifest.json")
    msg = _make_sb_message(event)

    with patch("orchestration.function_app.requests.post") as mock_post:
        with pytest.raises(MalformedBatchError, match="run_bad_01"):
            process_bronze_manifest(msg)
        mock_post.assert_not_called()


def test_csv_event_is_ignored_without_error(monkeypatch):
    monkeypatch.setenv("TRIGGER_MODE", "databricks")
    event = build_mock_event("batch_001/orders.csv")
    msg = _make_sb_message(event)

    with patch("orchestration.function_app.requests.post") as mock_post:
        process_bronze_manifest(msg)
        mock_post.assert_not_called()


def test_corrupt_json_raises_invalid_payload_error():
    msg = _make_sb_message("{not-valid-json")
    with pytest.raises(InvalidEventPayloadError):
        process_bronze_manifest(msg)