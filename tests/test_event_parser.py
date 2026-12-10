from orchestration.event_parser import parse_event_grid_payload
from orchestration.simulate_event import build_mock_event


def test_parse_standard_batch_manifest():
    event = build_mock_event("batch_001/manifest.json")
    result = parse_event_grid_payload(event)

    assert result is not None
    assert result.run_type == "standard"
    assert result.batch_id == "batch_001"
    assert result.attempt_slug is None
    assert result.run_id is None
    assert result.base_dir == "bronze/batch_001"
    assert result.blob_path == "bronze/batch_001/manifest.json"


def test_parse_replay_batch_manifest():
    event = build_mock_event("batch_002/replays/retry_01/manifest.json")
    result = parse_event_grid_payload(event)

    assert result is not None
    assert result.run_type == "replay"
    assert result.batch_id == "batch_002"
    assert result.attempt_slug == "retry_01"
    assert result.base_dir == "bronze/batch_002/replays/retry_01"


def test_parse_malformed_manifest():
    event = build_mock_event("malformed/run_999/manifest.json")
    result = parse_event_grid_payload(event)

    assert result is not None
    assert result.run_type == "malformed"
    assert result.batch_id is None
    assert result.run_id == "run_999"
    assert result.base_dir == "bronze/malformed/run_999"


def test_ignore_csv_upload():
    event = build_mock_event("batch_001/transactions.csv")
    assert parse_event_grid_payload(event) is None


def test_ignore_non_committed_api():
    event = build_mock_event("batch_001/manifest.json", api="CreateFile")
    assert parse_event_grid_payload(event) is None


def test_ignore_wrong_event_type():
    event = build_mock_event("batch_001/manifest.json")
    event["eventType"] = "Microsoft.Storage.BlobDeleted"
    assert parse_event_grid_payload(event) is None


def test_ignore_unknown_bronze_path():
    event = build_mock_event("scratch/temp/manifest.json")
    assert parse_event_grid_payload(event) is None