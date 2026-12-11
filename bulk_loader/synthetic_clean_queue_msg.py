"""Send a representative clean-file message to the bulk-loader queue."""

import json
import os

from azure.core.exceptions import AzureError
from azure.identity import DefaultAzureCredential
from azure.storage.queue import QueueClient


QUEUE_ACCOUNT_URL = os.getenv("BULK_QUEUE_ACCOUNT_URL", "").rstrip("/")
QUEUE_NAME = os.getenv("BULK_QUEUE_NAME", "")
STORAGE_ACCOUNT_URL = os.getenv("BULK_STORAGE_ACCOUNT_URL", "").rstrip("/")
SOURCE_CONTAINER_NAME = os.getenv("BULK_STORAGE_CONTAINER", "testing")
PROCESSING_CONTAINER_NAME = os.getenv(
    "BULK_READY_TO_PROCESS_CONTAINER",
    "readytoprocess",
)
SOURCE_BLOB_NAME = "inbound/client1_valid_file.csv"
FILENAME = SOURCE_BLOB_NAME.rsplit("/", 1)[-1]
PROCESSING_BLOB_NAME = f"{SOURCE_CONTAINER_NAME}/{FILENAME}"


def require_setting(name: str, value: str) -> str:
    if not value:
        raise RuntimeError(f"{name} is not configured")
    return value


def build_message() -> dict[str, object]:
    storage_account_url = require_setting(
        "BULK_STORAGE_ACCOUNT_URL",
        STORAGE_ACCOUNT_URL,
    )
    return {
        "source_container": SOURCE_CONTAINER_NAME,
        "source_blob_name": SOURCE_BLOB_NAME,
        "processing_container": PROCESSING_CONTAINER_NAME,
        "processing_blob_name": PROCESSING_BLOB_NAME,
        "filename": FILENAME,
        "source_blob_uri": (
            f"{storage_account_url}/{SOURCE_CONTAINER_NAME}/{SOURCE_BLOB_NAME}"
        ),
        "scan_result": "No threats found",
        "scan_decision": "CLEAN",
        "scan_details": None,
        "correlation_id": "manual-test-correlation-id",
        "etag": "manual-test-etag",
        "scan_finished_time_utc": "2026-10-01T14:42:00Z",
    }


def create_queue_client() -> QueueClient:
    return QueueClient(
        account_url=require_setting("BULK_QUEUE_ACCOUNT_URL", QUEUE_ACCOUNT_URL),
        queue_name=require_setting("BULK_QUEUE_NAME", QUEUE_NAME),
        credential=DefaultAzureCredential(),
    )


def main() -> int:
    message_json = json.dumps(build_message())
    message_bytes = message_json.encode("utf-8")
    print(f"Message size: {len(message_bytes)} bytes")
    print(f"Message size: {len(message_bytes) / 1024:.2f} KiB")

    queue_client = create_queue_client()
    try:
        response = queue_client.send_message(message_json)
        print("Message successfully sent.")
        print(f"Message ID: {response.id}")
    except AzureError as exc:
        print("Failed to send message to Azure Storage Queue.")
        print(f"Exception type: {type(exc).__name__}")
        print(f"Error: {exc}")
        return 1
    finally:
        queue_client.close()

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
