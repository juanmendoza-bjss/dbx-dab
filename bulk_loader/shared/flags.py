import json
from pathlib import PurePosixPath
from time import monotonic
from datetime import datetime

from .timestamps import utc_timestamp
from .config import OUTBOUND_BLOB_TAGS, READ_DIRECTORY


def metrics(
    status: str,
    reason: str,
    processed: int,
    successes: int,
    partial_failures: int,
    started: float,
    completed_at: datetime,
) -> dict:
    return {
        "status": status,
        "reason": reason,
        "total_records_processed": processed,
        "total_successes": successes,
        "total_partial_failures": partial_failures,
        "process_timestamp_utc": completed_at.isoformat().replace("+00:00", "Z"),
        "process_duration": round(monotonic() - started, 3),
    }


def write_flag(
    container,
    client: str,
    filename: str,
    status: str,
    flag_metrics: dict,
    completed_at: datetime,
) -> None:
    """Write a timestamped flag matching status."""
    suffixes = {
        "SUCCESS": "success",
        "PARTIAL": "partial",
        "FAILED": "fail",
    }
    try:
        suffix = suffixes[status.upper()]
    except KeyError as exc:
        raise ValueError(f"Unsupported flag status: {status}") from exc

    stem = PurePosixPath(filename).stem
    flag_name = (
        f"{READ_DIRECTORY}/{stem}_{suffix}_"
        f"{utc_timestamp(completed_at)}.flg"
    )
    container.upload_blob(
        name=flag_name,
        data=(json.dumps(flag_metrics, indent=2) + "\n").encode("utf-8"),
        overwrite=True,
        tags=OUTBOUND_BLOB_TAGS,
    )
