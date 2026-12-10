from __future__ import annotations

import argparse
import json
import uuid
from datetime import datetime, timezone
from typing import Any

from orchestration.event_parser import parse_event_grid_payload


def build_mock_event(
    relative_blob_path: str,
    storage_account: str = "chronosledgerdevsa",
    api: str = "FlushWithClose",
) -> dict[str, Any]:
    event_id = str(uuid.uuid4())
    now = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    return {
        "topic": f"/subscriptions/00000000-0000-0000-0000-000000000000/resourceGroups/rg-chronosledger/providers/Microsoft.Storage/storageAccounts/{storage_account}",
        "subject": f"/blobServices/default/containers/bronze/blobs/{relative_blob_path}",
        "eventType": "Microsoft.Storage.BlobCreated",
        "id": event_id,
        "data": {
            "api": api,
            "clientRequestId": str(uuid.uuid4()),
            "requestId": str(uuid.uuid4()),
            "eTag": "0x8DD1A2B3C4D5E6F",
            "contentType": "application/json" if relative_blob_path.endswith(".json") else "text/csv",
            "contentLength": 512,
            "blobType": "BlockBlob",
            "url": f"https://{storage_account}.dfs.core.windows.net/bronze/{relative_blob_path}",
            "sequencer": "000000000000000000000000000000000000000000000001",
        },
        "dataVersion": "2",
        "metadataVersion": "1",
        "eventTime": now,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Simulate ADLS Gen2 Event Grid triggers.")
    parser.add_argument(
        "--mode",
        choices=["standard", "replay", "malformed", "csv-ignored"],
        required=True,
    )
    parser.add_argument("--batch", type=int, default=1, help="Batch number (1 or 2)")
    parser.add_argument("--attempt", default="attempt_01", help="Replay attempt slug")
    parser.add_argument("--run-id", default="run_20261210_01", help="Malformed run ID")
    args = parser.parse_args()

    batch_id = f"batch_{args.batch:03d}"
    path_map = {
        "standard": f"{batch_id}/manifest.json",
        "replay": f"{batch_id}/replays/{args.attempt}/manifest.json",
        "malformed": f"malformed/{args.run_id}/manifest.json",
        "csv-ignored": f"{batch_id}/transactions.csv",
    }

    raw_event = build_mock_event(path_map[args.mode])
    parsed = parse_event_grid_payload(raw_event)

    print("=== RAW EVENT GRID PAYLOAD ===")
    print(json.dumps(raw_event, indent=2))
    print("\n=== PARSED TRIGGER OUTPUT ===")
    print(json.dumps(parsed.to_dict(), indent=2) if parsed else "IGNORED (None)")


if __name__ == "__main__":
    main()