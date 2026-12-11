"""Blueprint for clean CSV queue processing (Function 2)."""
import json
import logging
from time import monotonic

import azure.functions as func

from shared.api_client import CriticalApiFailure, call_insurance_api
from shared.blob_storage import create_blob_service_client, delete_blob
from shared.config import (
    OUTBOUND_BLOB_TAGS,
    QUEUE_CONNECTION_PREFIX,
    QUEUE_NAME,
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
    connection=QUEUE_CONNECTION_PREFIX,
)
def process_client_csv(queue_message: func.QueueMessage) -> None:
    started = monotonic()
    source_blob_name = ""
    source_client = "unknown"
    filename = "unknown.csv"
    source_container = None

    try:
        message = json.loads(queue_message.get_body().decode("utf-8"))
        if not isinstance(message, dict):
            raise ValueError("Queue message must contain a JSON object")
        source_blob_name = str(message.get("source_blob_name") or "")
        source_container_name = str(message.get("source_container") or "")
        processing_container_name = str(message.get("processing_container") or "")
        processing_blob_name = str(message.get("processing_blob_name") or "")
        source_client = source_container_name
        filename = str(message.get("filename") or "")
        source_blob_uri = str(message.get("source_blob_uri") or "")
        if not source_blob_uri:
            raise ValueError("Queue message is missing source_blob_uri")
        details = get_blob_details_from_uri(source_blob_uri)
        if (
            details["container"] != source_container_name
            or details["blob_name"] != source_blob_name
        ):
            raise ValueError(
                "Queue message path fields do not match source_blob_uri"
            )
        source_client = details["client"]
        filename = details["filename"]
        if not source_container_name or not source_blob_name or not filename:
            raise ValueError(
                "Queue message is missing source container, source blob name, or filename"
            )
        if not processing_container_name or not processing_blob_name:
            raise ValueError(
                "Queue message is missing processing container or processing blob name"
            )
        scan_decision_value = message.get("scan_decision")
        if not isinstance(scan_decision_value, str) or not scan_decision_value.strip():
            raise ValueError("Queue message is missing scan_decision")
        scan_decision = scan_decision_value.upper()

        storage_client = create_blob_service_client()
        source_container = storage_client.get_container_client(
            source_container_name
        )
        processing_container = storage_client.get_container_client(
            processing_container_name
        )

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
                source_container,
                source_client,
                filename,
                "FAILED",
                flag,
                flag_completed_at,
            )
            logging.warning(
                "Non-clean malware result recorded for %s: %s",
                source_blob_name,
                reason,
            )
            return

        raw_csv = processing_container.download_blob(processing_blob_name).readall()
        validate_input_csv(raw_csv, filename)
        vrms = extract_validated_vrms(raw_csv)
        record_count = len(vrms)
    except (ValueError, UnicodeError, json.JSONDecodeError) as exc:
        logging.error("Queue message or CSV validation failed: %s", exc)
        if source_container is None:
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
        write_flag(
            source_container,
            source_client,
            filename,
            "FAILED",
            flag,
            flag_completed_at,
        )
        logging.warning("CSV validation failed for %s: %s", source_blob_name, exc)
        return
    except Exception:
        logging.exception(
            "Unable to retrieve or validate queued file %s", source_blob_name
        )
        raise

    api_rows: list[dict[str, str]] = []
    successes = 0
    partial_failures = 0
    processed_records = 0
    try:
        for vrm in vrms:
            rows = call_insurance_api(vrm, source_client)
            api_rows.extend(rows)
            processed_records += 1

            if rows and rows[0]["api_status_code"] == "200":
                successes += 1
            else:
                partial_failures += 1
    except CriticalApiFailure as exc:
        flag_completed_at = utc_now()
        flag = metrics(
            status="FAILED",
            reason=str(exc),
            processed=processed_records,
            successes=successes,
            partial_failures=partial_failures,
            started=started,
            completed_at=flag_completed_at,
        )
        write_flag(
            source_container,
            source_client,
            filename,
            "FAILED",
            flag,
            flag_completed_at,
        )
        logging.error("Critical API failure for %s: %s", source_blob_name, exc)
        return

    status = "SUCCESS" if partial_failures == 0 else "PARTIAL"
    reason = "None" if status == "SUCCESS" else "One or more records failed validation or API processing"
    result_blob_name = output_name(filename, utc_now())
    source_container.upload_blob(
        name=result_blob_name,
        data=build_output_csv(api_rows),
        overwrite=True,
        tags=OUTBOUND_BLOB_TAGS,
    )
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
    write_flag(
        source_container,
        source_client,
        filename,
        status,
        flag,
        flag_completed_at,
    )
    delete_blob(processing_container, processing_blob_name)
    logging.info(
        "Insurance API processing completed for %s: %s", source_blob_name, flag
    )
