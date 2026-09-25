"""Function 2: process clean CSV files and call the insurance API."""

import logging
import os
from pathlib import PurePosixPath
from time import monotonic

import azure.functions as func
from azure.storage.blob import BlobServiceClient

from shared.api_client import CriticalApiFailure, call_insurance_api
from shared.config import (
    LANDING_DIRECTORY,
    STORAGE_CONNECTION_SETTING,
    STORAGE_CONTAINER_NAME,
)
from shared.csv_validation import extract_validated_vrms, validate_input_csv
from shared.flags import build_metrics, write_flag
from shared.output import build_output_csv, build_output_name
from shared.paths import get_client_and_filename, relative_blob_name, utc_now

bp = func.Blueprint()


@bp.function_name(name="ProcessClientCsv")
@bp.blob_trigger(
    arg_name="input_blob",
    path=f"{STORAGE_CONTAINER_NAME}/{LANDING_DIRECTORY}/{{client}}/{{filename}}",
    connection=STORAGE_CONNECTION_SETTING,
)
def process_client_csv(input_blob: func.InputStream) -> None:
    started = monotonic()
    blob_name = input_blob.name
    completed_at = utc_now()
    storage = BlobServiceClient.from_connection_string(
        os.environ[STORAGE_CONNECTION_SETTING]
    )
    container = storage.get_container_client(STORAGE_CONTAINER_NAME)

    try:
        client, filename = get_client_and_filename(blob_name)
        result_name = build_output_name(client, filename, completed_at)
        if not filename.lower().endswith(".csv"):
            raise ValueError("Only files with a .csv extension can be processed")
        raw = input_blob.read()
        validate_input_csv(raw)
        vrms = extract_validated_vrms(raw)
    except (ValueError, UnicodeError) as exc:
        client = locals().get("client", "unknown")
        filename = locals().get("filename", PurePosixPath(blob_name).name)
        flag = build_metrics(
            status="FAILED",
            reason=str(exc),
            processed=0,
            successes=0,
            partial_failures=0,
            started=started,
        )
        write_flag(container, client, filename, "FAILED", flag)
        logging.warning("CSV validation failed for %s: %s", blob_name, exc)
        return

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
        flag = build_metrics(
            status="FAILED",
            reason=str(exc),
            processed=len(api_rows),
            successes=successes,
            partial_failures=partial_failures,
            started=started,
        )
        write_flag(container, client, filename, "FAILED", flag)
        logging.error("Critical API failure for %s: %s", blob_name, exc)
        return

    status = "SUCCESS" if partial_failures == 0 else "PARTIAL"
    reason = "None" if status == "SUCCESS" else "One or more records failed API processing"
    container.upload_blob(
        name=result_name,
        data=build_output_csv(api_rows),
        overwrite=True,
    )
    flag = build_metrics(
        status=status,
        reason=reason,
        processed=len(vrms),
        successes=successes,
        partial_failures=partial_failures,
        started=started,
    )
    write_flag(container, client, filename, status, flag)
    container.delete_blob(relative_blob_name(blob_name))
    logging.info("Insurance API processing completed for %s: %s", blob_name, flag)
