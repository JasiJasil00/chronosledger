#!/usr/bin/env python3
"""
ChronosLedger — Bronze Layer DataLake Uploader (Phase 2)

Uploads generated batch CSVs first and manifest.json strictly LAST to ADLS Gen2
using DefaultAzureCredential (az login, zero hardcoded keys).
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import List, Optional

from azure.core.exceptions import AzureError
from azure.identity import DefaultAzureCredential
from azure.storage.filedatalake import DataLakeServiceClient

DEFAULT_DATA_DIR = Path("data/generated")
DEFAULT_MALFORMED_FILE = Path("tests/malformed.csv")
DEFAULT_FILESYSTEM = "bronze"


@dataclass(frozen=True)
class UploadItem:
    local_path: Optional[Path]
    remote_path: str
    content_bytes: Optional[bytes] = None
    content_type: str = "application/octet-stream"

    @property
    def source_label(self) -> str:
        return str(self.local_path) if self.local_path else "<generated-in-memory>"


def join_remote_path(*parts: str) -> str:
    cleaned = [p.strip("/") for p in parts if p and p.strip("/")]
    return "/".join(cleaned)


def build_batch_upload_plan(
    batch_num: int,
    data_dir: Path,
    prefix: str,
    is_replay: bool = False,
    attempt_id: Optional[str] = None,
) -> List[UploadItem]:
    batch_name = f"batch_{batch_num:03d}"
    batch_dir = data_dir / batch_name

    if not batch_dir.is_dir():
        raise FileNotFoundError(
            f"Batch directory not found: {batch_dir}. "
            "Run producer/batch_generator.py first."
        )

    manifest_path = batch_dir / "manifest.json"
    if not manifest_path.is_file():
        raise FileNotFoundError(f"Missing manifest.json in {batch_dir}")

    csv_files = sorted(batch_dir.glob("*.csv"))
    if not csv_files:
        raise FileNotFoundError(f"No CSV files found in {batch_dir}")

    if is_replay:
        attempt_slug = attempt_id or datetime.now(timezone.utc).strftime(
            "attempt_%Y%m%dT%H%M%SZ"
        )
        remote_dir = join_remote_path(prefix, batch_name, "replays", attempt_slug)
    else:
        attempt_slug = None
        remote_dir = join_remote_path(prefix, batch_name)

    plan: List[UploadItem] = []

    # 1. Data CSVs FIRST (deterministic order)
    for csv_path in csv_files:
        plan.append(
            UploadItem(
                local_path=csv_path,
                remote_path=join_remote_path(remote_dir, csv_path.name),
                content_type="text/csv",
            )
        )

    # 2. manifest.json STRICTLY LAST (triggers Event Grid after all CSVs exist)
    manifest_data = json.loads(manifest_path.read_text(encoding="utf-8"))
    if is_replay:
        # Preserve logical batch_id while recording replay metadata
        manifest_data.setdefault("batch_id", batch_name)
        manifest_data["is_replay"] = True
        manifest_data["replay_attempt"] = attempt_slug
        manifest_bytes = json.dumps(manifest_data, indent=2).encode("utf-8")
        plan.append(
            UploadItem(
                local_path=None,
                remote_path=join_remote_path(remote_dir, "manifest.json"),
                content_bytes=manifest_bytes,
                content_type="application/json",
            )
        )
    else:
        plan.append(
            UploadItem(
                local_path=manifest_path,
                remote_path=join_remote_path(remote_dir, "manifest.json"),
                content_type="application/json",
            )
        )

    return plan


def build_malformed_upload_plan(
    malformed_file: Path,
    prefix: str,
) -> List[UploadItem]:
    if not malformed_file.is_file():
        raise FileNotFoundError(f"Malformed test file not found: {malformed_file}")

    run_id = datetime.now(timezone.utc).strftime("malformed_%Y%m%dT%H%M%SZ")
    remote_dir = join_remote_path(prefix, "malformed", run_id)

    manifest_payload = {
        "batch_id": run_id,
        "status": "malformed_test",
        "files": [malformed_file.name],
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
    }

    return [
        # 1. Malformed CSV first
        UploadItem(
            local_path=malformed_file,
            remote_path=join_remote_path(remote_dir, malformed_file.name),
            content_type="text/csv",
        ),
        # 2. manifest.json last to fire Event Grid
        UploadItem(
            local_path=None,
            remote_path=join_remote_path(remote_dir, "manifest.json"),
            content_bytes=json.dumps(manifest_payload, indent=2).encode("utf-8"),
            content_type="application/json",
        ),
    ]


def execute_upload(
    plan: List[UploadItem],
    account_name: str,
    filesystem_name: str,
    dry_run: bool,
) -> None:
    account_url = f"https://{account_name}.dfs.core.windows.net"

    if dry_run:
        print(f"[DRY-RUN] Target Account   : {account_url}")
        print(f"[DRY-RUN] Target Filesystem: {filesystem_name}")
        print(f"[DRY-RUN] Upload Order ({len(plan)} files — manifest.json LAST):")
        for idx, item in enumerate(plan, start=1):
            full_uri = f"{filesystem_name}/{item.remote_path}"
            print(f"  {idx}. {item.source_label} -> {full_uri}")
            if item.content_bytes and item.remote_path.endswith("manifest.json"):
                print(f"     [manifest payload] {item.content_bytes.decode('utf-8').splitlines()[0]} ...")
        print("[DRY-RUN] Complete. No Azure calls were made.")
        return

    credential = DefaultAzureCredential()
    service_client = DataLakeServiceClient(
        account_url=account_url,
        credential=credential,
    )
    fs_client = service_client.get_file_system_client(filesystem_name)

    print(f"[UPLOAD] Target: {account_url}/{filesystem_name}")
    for idx, item in enumerate(plan, start=1):
        file_client = fs_client.get_file_client(item.remote_path)
        data = (
            item.content_bytes
            if item.content_bytes is not None
            else item.local_path.read_bytes()
        )
        file_client.upload_data(data, overwrite=True)
        print(
            f"  [{idx}/{len(plan)}] Uploaded {item.source_label} "
            f"-> {filesystem_name}/{item.remote_path} ({len(data)} bytes)"
        )

    print("[UPLOAD] Complete. manifest.json uploaded last.")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Upload ChronosLedger batches to ADLS Gen2 Bronze layer."
    )
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument(
        "--batch",
        type=int,
        help="Batch number to upload (e.g., 1 or 2).",
    )
    mode.add_argument(
        "--malformed",
        action="store_true",
        help="Upload tests/malformed.csv to test pipeline quarantine/error handling.",
    )

    parser.add_argument(
        "--replay",
        action="store_true",
        help="Upload batch to a distinct replays/<attempt> path without overwriting original Bronze data.",
    )
    parser.add_argument(
        "--attempt",
        type=str,
        default=None,
        help="Optional replay attempt folder name (e.g., attempt_002). Defaults to UTC timestamp.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print the exact upload plan without authenticating or calling Azure.",
    )
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=DEFAULT_DATA_DIR,
        help=f"Directory containing generated batches (default: {DEFAULT_DATA_DIR}).",
    )
    parser.add_argument(
        "--malformed-file",
        type=Path,
        default=DEFAULT_MALFORMED_FILE,
        help=f"Path to malformed CSV (default: {DEFAULT_MALFORMED_FILE}).",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()

    if args.replay and args.batch is None:
        print("Error: --replay can only be used with --batch.", file=sys.stderr)
        return 2

    account_name = os.getenv("AZURE_STORAGE_ACCOUNT_NAME")
    filesystem_name = os.getenv("AZURE_STORAGE_FILESYSTEM", DEFAULT_FILESYSTEM)
    prefix = os.getenv("AZURE_STORAGE_PREFIX", "")

    if not account_name:
        if args.dry_run:
            account_name = "<AZURE_STORAGE_ACCOUNT_NAME>"
        else:
            print(
                "Error: AZURE_STORAGE_ACCOUNT_NAME is not set. "
                "Export it or pass --dry-run to test locally.",
                file=sys.stderr,
            )
            return 1

    try:
        if args.malformed:
            plan = build_malformed_upload_plan(args.malformed_file, prefix=prefix)
        else:
            plan = build_batch_upload_plan(
                batch_num=args.batch,
                data_dir=args.data_dir,
                prefix=prefix,
                is_replay=args.replay,
                attempt_id=args.attempt,
            )

        execute_upload(
            plan=plan,
            account_name=account_name,
            filesystem_name=filesystem_name,
            dry_run=args.dry_run,
        )
        return 0
    except (FileNotFoundError, AzureError, ValueError) as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())