"""Blueprint for clean CSV queue processing (Function 2)."""
import json
import logging
from time import monotonic

import azure.functions as func

from shared.api_client import CriticalApiFailure, call_insurance_api
from shared.blob_storage import create_blob_service_client, delete_blob
from shared.config import (
    QUEUE_NAME,
    STORAGE_CONNECTION_SETTING,
)
from shared.csv_validation import extract_validated_vrms, validate_input_csv
from shared.flags import metrics, write_flag
from shared.output_csv import build_output_csv, output_name
from shared.paths import get_blob_details_from_uri
from shared.timestamps import utc_now


bp = func.Blueprint()

@bp.function_name(name="ClientCsvBulkProcessing")
@bp.queue_trigger(
    arg_name="queue_message",
    queue_name=QUEUE_NAME,
    connection=STORAGE_CONNECTION_SETTING,
)
def process_client_csv(queue_message: func.QueueMessage) -> None:
    started = monotonic()
    blob_name = ""
    client = "unknown"
    filename = "unknown.csv"
    container = None

    try:
        message = json.loads(queue_message.get_body().decode("utf-8"))
        if not isinstance(message, dict):
            raise ValueError("Queue message must contain a JSON object")
        blob_name = str(message.get("blob_name") or "")
        container_name = str(message.get("container") or "")
        client = container_name
        filename = str(message.get("filename") or "")
        blob_uri = str(message.get("blob_uri") or "")
        if blob_uri:
            details = get_blob_details_from_uri(blob_uri)
            if details["container"] != container_name or details["blob_name"] != blob_name:
                raise ValueError("Queue message path fields do not match blob_uri")
            client = details["client"]
            filename = details["filename"]
        if not container_name or not blob_name or not filename:
            raise ValueError("Queue message is missing container, blob_name, or filename")

        storage_client = create_blob_service_client()
        container = storage_client.get_container_client(container_name)

        scan_decision = str(message.get("scan_decision") or "CLEAN").upper()
        if scan_decision != "CLEAN":
            scan_result = str(message.get("scan_result") or scan_decision)
            scan_details = message.get("scan_details") or "None"
            reason = f"Malware scan result: {scan_result}; details: {scan_details}"
            flag_completed_at = utc_now()
            flag = metrics(
                status="FAILED",
                reason=reason,
                processed=0,
                successes=0,
                partial_failures=0,
                started=started,
                completed_at=flag_completed_at,
            )
            write_flag(
                container,
                client,
                filename,
                "FAILED",
                flag,
                flag_completed_at,
            )
            logging.warning(
                "Non-clean malware result recorded for %s: %s",
                blob_name,
                reason,
            )
            return

        raw_csv = container.download_blob(blob_name).readall()
        validate_input_csv(raw_csv, filename)
        vrms = extract_validated_vrms(raw_csv)
        record_count = len(vrms)
    except (ValueError, UnicodeError, json.JSONDecodeError) as exc:
        logging.error("Queue message or CSV validation failed: %s", exc)
        if container is None:
            logging.error("Unable to write a failure flag because storage was not initialised")
            raise
        flag_completed_at = utc_now()
        flag = metrics(
            status="FAILED",
            reason=str(exc),
            processed=0,
            successes=0,
            partial_failures=0,
            started=started,
            completed_at=flag_completed_at
        )
        write_flag(container, client, filename, "FAILED", flag, flag_completed_at)
        logging.warning("CSV validation failed for %s: %s", blob_name, exc)
        return
    except Exception:
        logging.exception("Unable to retrieve or validate queued file %s", blob_name)
        raise

    api_rows: list[dict[str, str]] = []
    successes = 0
    partial_failures = 0
    try:
        for vrm in vrms:
            row = call_insurance_api(vrm)
            api_rows.append(row)
            if row["api_status_code"] == "200":
                successes += 1
            else:
                partial_failures += 1
    except CriticalApiFailure as exc:
        flag_completed_at = utc_now()
        flag = metrics(
            status="FAILED",
            reason=str(exc),
            processed=len(api_rows),
            successes=successes,
            partial_failures=partial_failures,
            started=started,
            completed_at=flag_completed_at,
        )
        write_flag(container, client, filename, "FAILED", flag, flag_completed_at)
        logging.error("Critical API failure for %s: %s", blob_name, exc)
        return

    status = "SUCCESS" if partial_failures == 0 else "PARTIAL"
    reason = "None" if status == "SUCCESS" else "One or more records failed validation or API processing"
    result_blob_name = output_name(filename, utc_now())
    container.upload_blob(name=result_blob_name, data=build_output_csv(api_rows), overwrite=True)
    flag_completed_at = utc_now()
    flag = metrics(
        status=status,
        reason=reason,
        processed=record_count,
        successes=successes,
        partial_failures=partial_failures,
        started=started,
        completed_at=flag_completed_at,
    )
    write_flag(container, client, filename, status, flag, flag_completed_at)
    delete_blob(container, blob_name)
    logging.info("Insurance API processing completed for %s: %s", blob_name, flag)
