"""Storage Queue operations shared by function blueprints."""

import json
import logging

from azure.core.exceptions import AzureError
from azure.storage.queue import QueueClient

from .config import QUEUE_ACCOUNT_URL, QUEUE_NAME
from .credentials import create_storage_credential
from .paths import get_client_and_filename

def queue_message_for_scan_result(parsed_scan: dict[str, object]) -> dict[str, object]:
    """Build the stable scan-result message for ClientCsvBulkProcessing."""
    blob_uri = str(parsed_scan["blob_uri"])
    blob_path = blob_uri.split(".net/", 1)[-1]
    container, separator, blob_name = blob_path.partition("/")
    if not separator or not container or not blob_name:
        raise ValueError("Malware event contains an invalid blob URI")

    client, filename = get_client_and_filename(f"{container}/{blob_name}")
    return {
        "container": container,
        "blob_name": blob_name,
        "client": client,
        "filename": filename,
        "blob_uri": blob_uri,
        "scan_result": parsed_scan["scan_result"],
        "scan_decision": parsed_scan["decision"],
        "scan_details": parsed_scan.get("scan_details"),
        "correlation_id": parsed_scan.get("correlation_id"),
        "etag": parsed_scan.get("etag"),
        "scan_finished_time_utc": parsed_scan.get("scan_finished_time_utc"),
    }


def create_queue_client() -> QueueClient:
    """Create an Azure Queue Storage client on demand."""
    if not QUEUE_ACCOUNT_URL:
        raise RuntimeError("BULK_QUEUE_ACCOUNT_URL is not configured")

    return QueueClient(
        account_url=QUEUE_ACCOUNT_URL,
        queue_name=QUEUE_NAME,
        credential=create_storage_credential(),
    )


def enqueue_clean_file(message: dict[str, object]) -> None:
    """Send a scan-result message to the dedicated bulk-loader queue."""
    queue = create_queue_client()
    try:
        queue.send_message(json.dumps(message))
        logging.info(
            "Queue message sent successfully: queue=%s blob_name=%s",
            QUEUE_NAME,
            message.get("blob_name"),
        )
    except AzureError:
        logging.exception(
            "Azure Storage Queue message send failed: queue=%s",
            QUEUE_NAME,
        )
        raise
    finally:
        queue.close()
