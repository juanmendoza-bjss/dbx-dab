"""Storage Queue operations shared by function blueprints."""

import json
import logging
import os

from azure.core.exceptions import AzureError
from azure.storage.queue import QueueClient

from .config import QUEUE_CONNECTION_SETTING, QUEUE_NAME


def enqueue_message(message: dict[str, object]) -> None:
    connection = os.getenv(QUEUE_CONNECTION_SETTING)
    if not connection:
        raise RuntimeError(f"{QUEUE_CONNECTION_SETTING} is not configured")
    queue: QueueClient | None = None
    try:
        queue = QueueClient.from_connection_string(conn_str=connection, queue_name=QUEUE_NAME)
        queue.send_message(json.dumps(message))
    except AzureError as exc:
        logging.exception("Azure Storage Queue message send failed: queue=%s", QUEUE_NAME)
        raise RuntimeError(f"Could not send message to Storage Queue {QUEUE_NAME!r}") from exc
    finally:
        if queue is not None:
            queue.close()
