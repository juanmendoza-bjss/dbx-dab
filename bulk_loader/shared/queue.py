"""Storage Queue operations shared by function blueprints."""

import json
import logging

from azure.core.exceptions import AzureError
from azure.storage.queue import QueueClient

from .config import (
    QUEUE_ACCOUNT_URL,
    QUEUE_NAME,
    READY_TO_PROCESS_CONTAINER,
)
from .credentials import create_storage_credential
from .paths import get_blob_details_from_uri

def queue_message_for_scan_result(parsed_scan: dict[str, object]) -> dict[str, object]:
    """Build the queue message for source and ready-to-process locations."""
    blob_uri = str(parsed_scan["blob_uri"])
    details = get_blob_details_from_uri(blob_uri)

    source_container = details["container"]
    source_blob_name = details["blob_name"]
    client = details["client"]
    filename = details["filename"]
    processing_blob_name = f"{client}/{filename}"

    return {
        "source_container": source_container,
        "source_blob_name": source_blob_name,
        "processing_container": READY_TO_PROCESS_CONTAINER,
        "processing_blob_name": processing_blob_name,
        "filename": filename,
        "source_blob_uri": blob_uri,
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


def enqueue_scan_result(message: dict[str, object]) -> None:
    """Send a scan-result message to the dedicated bulk-loader queue."""
    queue = create_queue_client()
    try:
        queue.send_message(json.dumps(message))
        logging.info(
            "Queue message sent successfully: queue=%s source_blob_name=%s",
            QUEUE_NAME,
            message.get("source_blob_name"),
        )
    except AzureError:
        logging.exception(
            "Azure Storage Queue message send failed: queue=%s",
            QUEUE_NAME,
        )
        raise
    finally:
        queue.close()
