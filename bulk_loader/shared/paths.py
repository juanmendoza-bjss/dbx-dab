"""Blob path and UTC helpers."""
from datetime import datetime, timezone
from pathlib import PurePosixPath
from .config import LANDING_DIRECTORY

def utc_now() -> datetime:
    return datetime.now(timezone.utc)

def relative_blob_name(blob_name: str) -> str:
    return blob_name.split("/", 1)[1] if "/" in blob_name else blob_name

def get_client_and_filename(blob_name: str) -> tuple[str, str]:
    relative = PurePosixPath(relative_blob_name(blob_name))
    if len(relative.parts) != 3 or relative.parts[0] != LANDING_DIRECTORY:
        raise ValueError(f"Expected file path {LANDING_DIRECTORY}/{{client}}/{{filename}}")
    client, filename = relative.parts[1], relative.parts[2]
    if not client or not filename:
        raise ValueError("Client directory and filename are required")
    return client, filename
