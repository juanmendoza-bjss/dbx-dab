"""Blueprint for clean CSV queue processing (Function 2)."""
import json
import logging
import os
from time import monotonic

import azure.functions as func
from azure.storage.blob import BlobServiceClient

from shared.api_client import CriticalApiFailure, call_insurance_api
from shared.config import QUEUE_CONNECTION_SETTING, QUEUE_NAME, STORAGE_CONNECTION_SETTING, STORAGE_CONTAINER_NAME
from shared.csv_validation import extract_validated_vrms, validate_input_csv
from shared.flags import build_metrics, write_flag
from shared.output import build_output_csv, build_output_name
from shared.paths import get_client_and_filename, utc_now

bp = func.Blueprint()


@bp.function_name(name="ClientCsvBulkProcessing")
@bp.queue_trigger(arg_name="queue_message", queue_name=QUEUE_NAME, connection=QUEUE_CONNECTION_SETTING)
def process_client_csv(queue_message: func.QueueMessage) -> None:
    started = monotonic()
    blob_name = ""
    client = "unknown"
    filename = "unknown.csv"

    try:
        message = json.loads(queue_message.get_body().decode("utf-8"))
        if not isinstance(message, dict):
            raise ValueError("Queue message must contain a JSON object")
        blob_name = str(message.get("blob_name") or "")
        container_name = str(message.get("container") or STORAGE_CONTAINER_NAME)
        client, filename = get_client_and_filename(f"{container_name}/{blob_name}")
        connection = os.getenv(STORAGE_CONNECTION_SETTING)
        if not connection:
            raise RuntimeError(f"{STORAGE_CONNECTION_SETTING} is not configured")
        storage = BlobServiceClient.from_connection_string(connection)
        container = storage.get_container_client(container_name)
        raw = container.download_blob(blob_name).readall()
        validate_input_csv(raw, filename)
        vrms = extract_validated_vrms(raw)
    except (ValueError, UnicodeError, json.JSONDecodeError) as exc:
        logging.error("Queue message or CSV validation failed: %s", exc)
        if "container" not in locals():
            raise
        flag, completed_at = build_metrics("FAILED", str(exc), 0, 0, 0, started)
        write_flag(container, client, filename, "FAILED", flag, completed_at)
        return
    except Exception:
        logging.exception("Unable to retrieve or validate queued file %s", blob_name)
        raise

    rows: list[dict[str, str]] = []
    successes = 0
    partial_failures = 0
    try:
        for vrm in vrms:
            row = call_insurance_api(vrm)
            rows.append(row)
            if row["api_status_code"] == "200":
                successes += 1
            else:
                partial_failures += 1
    except CriticalApiFailure as exc:
        flag, completed_at = build_metrics("FAILED", str(exc), len(rows), successes, partial_failures, started)
        write_flag(container, client, filename, "FAILED", flag, completed_at)
        logging.error("Critical API failure for %s: %s", blob_name, exc)
        return

    status = "SUCCESS" if partial_failures == 0 else "PARTIAL"
    reason = "None" if status == "SUCCESS" else "One or more records failed API processing"
    container.upload_blob(name=build_output_name(client, filename, utc_now()), data=build_output_csv(rows), overwrite=True)
    flag, completed_at = build_metrics(status, reason, len(vrms), successes, partial_failures, started)
    write_flag(container, client, filename, status, flag, completed_at)
    container.delete_blob(blob_name)
    logging.info("Insurance API processing completed for %s: %s", blob_name, flag)
