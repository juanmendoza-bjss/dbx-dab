"""Shared Azure Blob Storage operations."""

import logging

from azure.storage.blob import BlobServiceClient

from .config import STORAGE_ACCOUNT_URL
from .credentials import create_storage_credential


def create_blob_service_client() -> BlobServiceClient:
    """Create a passwordless Blob Storage client on demand."""
    if not STORAGE_ACCOUNT_URL:
        raise RuntimeError("BULK_STORAGE_ACCOUNT_URL is not configured")
    return BlobServiceClient(
        account_url=STORAGE_ACCOUNT_URL,
        credential=create_storage_credential(),
    )


def delete_blob(container_client, blob_name: str) -> None:
    """Delete a blob using an already-created container client."""
    container_client.delete_blob(blob_name)


def copy_blob(
    source_container,
    source_blob_name: str,
    destination_container,
    destination_blob_name: str,
) -> None:
    """Start a server-side copy between Blob Storage containers."""
    source_blob = source_container.get_blob_client(source_blob_name)
    destination_blob = destination_container.get_blob_client(
        destination_blob_name
    )
    destination_blob.start_copy_from_url(source_blob.url)


def blob_exists(container_client, blob_name: str) -> bool:
    """Return whether a blob exists in a container."""
    blob_client = container_client.get_blob_client(blob_name)
    return bool(blob_client.exists())


def delete_input_blob(message: dict[str, object]) -> None:
    """Delete an input blob identified by a queue message."""
    storage_client = create_blob_service_client()
    try:
        container_name = str(message["container"])
        blob_name = str(message["blob_name"])
        container_client = storage_client.get_container_client(container_name)
        delete_blob(container_client, blob_name)
        logging.info(
            "Deleted non-clean input blob: container=%s blob_name=%s",
            container_name,
            blob_name,
        )
    finally:
        storage_client.close()
