"""Shared fixtures for the bulk-loader unit tests."""

import json
import os
import sys
from pathlib import Path
from unittest.mock import Mock

import pytest


PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

# Keep unit tests independent from a developer's local.settings.json. These
# values describe the test storage layout; Azure is never contacted.
os.environ.setdefault("BULK_LANDING_DIRECTORY", "inbound")
os.environ.setdefault("BULK_READ_DIRECTORY", "outbound")
os.environ.setdefault("BULK_QUEUE_NAME", "test-bulk-loader-queue")
os.environ.setdefault("BULK_QUEUE_CONNECTION_PREFIX", "BULK_QUEUE")
os.environ.setdefault(
    "BULK_STORAGE_ACCOUNT_URL",
    "https://testaccount.blob.core.windows.net",
)
os.environ.setdefault(
    "BULK_QUEUE_ACCOUNT_URL",
    "https://testaccount.queue.core.windows.net",
)


@pytest.fixture
def clean_scan_data() -> dict[str, object]:
    """Representative clean malware-scan payload."""
    return {
        "correlationId": "clean-correlation-id",
        "blobUri": (
            "https://tpidevsa.blob.core.windows.net/"
            "client1/inbound/client1_valid_file.csv"
        ),
        "eTag": "clean-etag",
        "scanFinishedTimeUtc": "2026-10-13T10:00:00Z",
        "scanResultType": "No threats found",
        "scanResultDetails": None,
    }


@pytest.fixture
def malicious_scan_data() -> dict[str, object]:
    """Representative infected malware-scan payload."""
    return {
        "correlationId": "malicious-correlation-id",
        "blobUri": (
            "https://tpidevsa.blob.core.windows.net/"
            "client1/inbound/client1_infected_file.csv"
        ),
        "eTag": "malicious-etag",
        "scanFinishedTimeUtc": "2026-10-13T10:01:00Z",
        "scanResultType": "Malicious",
        "scanResultDetails": {
            "malwareNamesFound": ["Test.Malware"],
            "sha256": "test-sha256",
        },
    }


@pytest.fixture
def not_scanned_data() -> dict[str, object]:
    """Representative malware-scan payload for an unscanned blob."""
    return {
        "correlationId": "not-scanned-correlation-id",
        "blobUri": (
            "https://tpidevsa.blob.core.windows.net/"
            "client1/inbound/client1_unscanned_file.csv"
        ),
        "eTag": "not-scanned-etag",
        "scanFinishedTimeUtc": "2026-10-13T10:02:00Z",
        "scanResultType": "Not scanned",
        "scanResultDetails": {
            "notScannedReason": "SAM259206: blob exceeded the maximum size"
        },
    }


@pytest.fixture
def error_scan_data() -> dict[str, object]:
    """Representative malware-scan payload for a scan error."""
    return {
        "correlationId": "error-correlation-id",
        "blobUri": (
            "https://tpidevsa.blob.core.windows.net/"
            "client1/inbound/client1_error_file.csv"
        ),
        "eTag": "error-etag",
        "scanFinishedTimeUtc": "2026-10-13T10:03:00Z",
        "scanResultType": "Error",
        "scanResultDetails": {"errorCode": "SAM259221"},
    }


@pytest.fixture
def clean_queue_message() -> dict[str, object]:
    """Queue message consumed by the clean-file processing function."""
    return {
        "source_container": "client1",
        "source_blob_name": "inbound/client1_valid_file.csv",
        "processing_container": "readytoprocess",
        "processing_blob_name": "client1/client1_valid_file.csv",
        "filename": "client1_valid_file.csv",
        "source_blob_uri": (
            "https://tpidevsa.blob.core.windows.net/"
            "client1/inbound/client1_valid_file.csv"
        ),
        "scan_result": "No threats found",
        "scan_decision": "CLEAN",
        "scan_details": None,
        "correlation_id": "clean-correlation-id",
        "etag": "clean-etag",
        "scan_finished_time_utc": "2026-10-13T10:00:00Z",
    }


@pytest.fixture
def queue_message() -> Mock:
    """Create a queue-message double from a JSON-serialisable payload."""

    def build(message: dict[str, object]) -> Mock:
        queue_message = Mock()
        queue_message.get_body.return_value = json.dumps(message).encode("utf-8")
        return queue_message

    return build


@pytest.fixture
def valid_csv_bytes() -> bytes:
    """Minimal valid CSV accepted by the input validator."""
    return b"vrm,reference\nAB12CDE,123\ncount=1\n"
