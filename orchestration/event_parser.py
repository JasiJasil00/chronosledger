from __future__ import annotations

import re
from dataclasses import asdict, dataclass
from typing import Any

SUBJECT_PREFIX = "/blobServices/default/containers/bronze/blobs/"
ALLOWED_APIS = {"FlushWithClose", "PutBlob"}

STANDARD_RE = re.compile(r"^(?P<batch_id>batch_\d+)/manifest\.json$")
REPLAY_RE = re.compile(
    r"^(?P<batch_id>batch_\d+)/replays/(?P<attempt_slug>[^/]+)/manifest\.json$"
)
MALFORMED_RE = re.compile(r"^malformed/(?P<run_id>[^/]+)/manifest\.json$")


@dataclass(frozen=True)
class ParsedTriggerEvent:
    event_id: str
    event_time: str
    run_type: str  # "standard" | "replay" | "malformed"
    batch_id: str | None
    attempt_slug: str | None
    run_id: str | None
    blob_path: str
    base_dir: str
    blob_url: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def parse_event_grid_payload(event: dict[str, Any]) -> ParsedTriggerEvent | None:
    """
    Validate and parse a single Azure Event Grid Microsoft.Storage.BlobCreated event.
    Returns ParsedTriggerEvent if the event should trigger downstream processing,
    or None if the event should be ignored.
    """
    if event.get("eventType") != "Microsoft.Storage.BlobCreated":
        return None

    subject: str = event.get("subject", "")
    if not subject.startswith(SUBJECT_PREFIX) or not subject.endswith("/manifest.json"):
        return None

    data: dict[str, Any] = event.get("data", {})
    if data.get("api") not in ALLOWED_APIS:
        return None

    relative_path = subject.removeprefix(SUBJECT_PREFIX)
    base_dir = relative_path.rsplit("/", 1)[0]
    blob_url = data.get("url", "")
    event_id = event.get("id", "")
    event_time = event.get("eventTime", "")

    if match := STANDARD_RE.match(relative_path):
        return ParsedTriggerEvent(
            event_id=event_id,
            event_time=event_time,
            run_type="standard",
            batch_id=match.group("batch_id"),
            attempt_slug=None,
            run_id=None,
            blob_path=f"bronze/{relative_path}",
            base_dir=f"bronze/{base_dir}",
            blob_url=blob_url,
        )

    if match := REPLAY_RE.match(relative_path):
        return ParsedTriggerEvent(
            event_id=event_id,
            event_time=event_time,
            run_type="replay",
            batch_id=match.group("batch_id"),
            attempt_slug=match.group("attempt_slug"),
            run_id=None,
            blob_path=f"bronze/{relative_path}",
            base_dir=f"bronze/{base_dir}",
            blob_url=blob_url,
        )

    if match := MALFORMED_RE.match(relative_path):
        return ParsedTriggerEvent(
            event_id=event_id,
            event_time=event_time,
            run_type="malformed",
            batch_id=None,
            attempt_slug=None,
            run_id=match.group("run_id"),
            blob_path=f"bronze/{relative_path}",
            base_dir=f"bronze/{base_dir}",
            blob_url=blob_url,
        )

    return None