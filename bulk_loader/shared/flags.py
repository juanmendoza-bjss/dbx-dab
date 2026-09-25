import json
from pathlib import PurePosixPath
from time import monotonic

from .paths import utc_now
from .config import READ_DIRECTORY


def build_metrics(status, reason, processed, successes, partial_failures, started):
    completed_at = utc_now()
    return {
        "status": status,
        "reason": reason,
        "total_records_processed": processed,
        "total_successes": successes,
        "total_partial_failures": partial_failures,
        "process_timestamp_utc": completed_at.isoformat().replace("+00:00", "Z"),
        "process_duration": round(monotonic() - started, 3),
    }


def write_flag(container, client, filename, status, flag_metrics):
    suffixes = {"SUCCESS": "success", "PARTIAL": "partial", "FAILED": "fail"}
    try:
        suffix = suffixes[status.upper()]
    except KeyError as exc:
        raise ValueError(f"Unsupported flag status: {status}") from exc
    flag_name = f"{READ_DIRECTORY}/{client}/{PurePosixPath(filename).stem}_{suffix}.flg"
    container.upload_blob(
        name=flag_name,
        data=(json.dumps(flag_metrics, indent=2) + "\n").encode("utf-8"),
        overwrite=True,
    )
