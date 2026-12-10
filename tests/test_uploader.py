import json
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from producer import uploader


@pytest.fixture
def sample_data_dir(tmp_path: Path) -> Path:
    batch_dir = tmp_path / "batch_002"
    batch_dir.mkdir(parents=True)
    (batch_dir / "ledger_entries.csv").write_text("id,amount\n1,100.0\n", encoding="utf-8")
    (batch_dir / "accounts.csv").write_text("account_id,name\nA1,Cash\n", encoding="utf-8")
    (batch_dir / "manifest.json").write_text(
        json.dumps({"batch_id": "batch_002", "files": ["accounts.csv", "ledger_entries.csv"]}),
        encoding="utf-8",
    )
    return tmp_path


@pytest.fixture
def sample_malformed_file(tmp_path: Path) -> Path:
    bad_csv = tmp_path / "malformed.csv"
    bad_csv.write_text("id,amount\n1,NOT_A_NUMBER\n", encoding="utf-8")
    return bad_csv


def test_batch_upload_plan_orders_csvs_before_manifest(sample_data_dir: Path) -> None:
    plan = uploader.build_batch_upload_plan(
        batch_num=2,
        data_dir=sample_data_dir,
        prefix="",
        is_replay=False,
    )

    remote_paths = [item.remote_path for item in plan]
    assert remote_paths == [
        "batch_002/accounts.csv",
        "batch_002/ledger_entries.csv",
        "batch_002/manifest.json",
    ]
    assert remote_paths[-1].endswith("manifest.json")


def test_replay_plan_isolates_path_and_preserves_batch_id(sample_data_dir: Path) -> None:
    plan = uploader.build_batch_upload_plan(
        batch_num=2,
        data_dir=sample_data_dir,
        prefix="",
        is_replay=True,
        attempt_id="attempt_002",
    )

    remote_paths = [item.remote_path for item in plan]
    assert remote_paths == [
        "batch_002/replays/attempt_002/accounts.csv",
        "batch_002/replays/attempt_002/ledger_entries.csv",
        "batch_002/replays/attempt_002/manifest.json",
    ]

    manifest_item = plan[-1]
    assert manifest_item.content_bytes is not None
    payload = json.loads(manifest_item.content_bytes.decode("utf-8"))
    assert payload["batch_id"] == "batch_002"
    assert payload["is_replay"] is True
    assert payload["replay_attempt"] == "attempt_002"


def test_malformed_upload_plan_puts_manifest_last(sample_malformed_file: Path) -> None:
    plan = uploader.build_malformed_upload_plan(
        malformed_file=sample_malformed_file,
        prefix="",
    )

    assert len(plan) == 2
    assert plan[0].remote_path.startswith("malformed/malformed_")
    assert plan[0].remote_path.endswith("/malformed.csv")
    assert plan[1].remote_path.endswith("/manifest.json")

    payload = json.loads(plan[1].content_bytes.decode("utf-8"))
    assert payload["status"] == "malformed_test"
    assert payload["files"] == ["malformed.csv"]


def test_dry_run_makes_zero_azure_calls(sample_data_dir: Path) -> None:
    plan = uploader.build_batch_upload_plan(
        batch_num=2,
        data_dir=sample_data_dir,
        prefix="",
    )

    with patch.object(uploader, "DefaultAzureCredential") as mock_cred, patch.object(
        uploader, "DataLakeServiceClient"
    ) as mock_client:
        uploader.execute_upload(
            plan=plan,
            account_name="testaccount",
            filesystem_name="bronze",
            dry_run=True,
        )

    mock_cred.assert_not_called()
    mock_client.assert_not_called()


def test_live_upload_calls_adls_in_strict_order(sample_data_dir: Path) -> None:
    plan = uploader.build_batch_upload_plan(
        batch_num=2,
        data_dir=sample_data_dir,
        prefix="",
    )

    uploaded_paths: list[str] = []

    mock_fs_client = MagicMock()

    def fake_get_file_client(remote_path: str) -> MagicMock:
        file_client = MagicMock()

        def fake_upload_data(data: bytes, overwrite: bool = False) -> None:
            assert overwrite is True
            assert len(data) > 0
            uploaded_paths.append(remote_path)

        file_client.upload_data.side_effect = fake_upload_data
        return file_client

    mock_fs_client.get_file_client.side_effect = fake_get_file_client

    mock_service_client = MagicMock()
    mock_service_client.get_file_system_client.return_value = mock_fs_client

    with patch.object(uploader, "DefaultAzureCredential") as mock_cred, patch.object(
        uploader, "DataLakeServiceClient", return_value=mock_service_client
    ) as mock_client_cls:
        uploader.execute_upload(
            plan=plan,
            account_name="chronosledgerdl",
            filesystem_name="bronze",
            dry_run=False,
        )

    mock_cred.assert_called_once()
    mock_client_cls.assert_called_once_with(
        account_url="https://chronosledgerdl.dfs.core.windows.net",
        credential=mock_cred.return_value,
    )
    assert uploaded_paths == [
        "batch_002/accounts.csv",
        "batch_002/ledger_entries.csv",
        "batch_002/manifest.json",
    ]