"""Azure Functions file-landing validation service.

This function validates CSV files after they arrive in:
    testing/landing/{client}/{filename}

Validated files and completion flags are written to:
    testing/read/{client}/

This project validates the CSV, calls the configured insurance API, and writes
a three-column result CSV with a completion flag.
"""

import csv
import io
import json
import logging
import os
from datetime import datetime, timezone
from pathlib import PurePosixPath
from time import monotonic

import azure.functions as func
import requests
from azure.storage.blob import BlobServiceClient

app = func.FunctionApp()

STORAGE_CONTAINER_NAME = os.getenv("BULK_STORAGE_CONTAINER", "testing")
LANDING_DIRECTORY = os.getenv("BULK_LANDING_DIRECTORY", "landing")
READ_DIRECTORY = os.getenv("BULK_READ_DIRECTORY", "read")
MAX_FILE_SIZE_BYTES = 1 * 1024 * 1024
INSURANCE_API_URL = os.getenv("INSURANCE_API_URL", "")
INSURANCE_API_TIMEOUT_SECONDS = float(os.getenv("INSURANCE_API_TIMEOUT_SECONDS", "30"))
BASE_OUTPUT_FIELDS = ["vrm", "api_status_code", "api_status_message"]
PAYLOAD_OUTPUT_FIELDS = [
    "policy_nbr",
    "ppcc",
    "cou_code",
    "cou_description",
    "eff_date",
    "exp_date",
    "type",
    "insurer",
    "usage_taxi_phv",
    "usage_goods",
    "usage_commercial",
    "policyholder_name",
    "policyholder_age",
    "policyholder_postcode",
    "named_driver_1_name",
    "named_driver_1_age",
    "named_driver_1_excluded",
    "named_driver_2_name",
    "named_driver_2_age",
    "named_driver_2_excluded",
    "named_driver_3_name",
    "named_driver_3_age",
    "named_driver_3_excluded",
    "named_driver_4_name",
    "named_driver_4_age",
    "named_driver_4_excluded",
    "named_driver_5_name",
    "named_driver_5_age",
    "named_driver_5_excluded",
    "named_driver_6_name",
    "named_driver_6_age",
    "named_driver_6_excluded",
    "create_date",
    "update_date",
    "upload_date",
]


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def utc_timestamp(value: datetime) -> str:
    return value.strftime("%Y%m%d%H%M%S")


def relative_blob_name(blob_name: str) -> str:
    """Return a blob name without the container prefix."""
    return blob_name.split("/", 1)[1] if "/" in blob_name else blob_name


def get_client_and_filename(blob_name: str) -> tuple[str, str]:
    relative = PurePosixPath(relative_blob_name(blob_name))
    if len(relative.parts) != 3 or relative.parts[0] != LANDING_DIRECTORY:
        raise ValueError("Expected file path landing/{client}/{filename}")

    client, filename = relative.parts[1], relative.parts[2]
    if not client or not filename:
        raise ValueError("Client directory and filename are required")
    return client, filename


def validate_input_csv(raw: bytes) -> None:
    """Validate the input file without returning its records.

    The existing bulkload format is retained: a single `vrm` header, one VRM
    per row, and a final `count=N` footer. Additional columns are ignored.
    """
    if len(raw) > MAX_FILE_SIZE_BYTES:
        raise ValueError("File exceeds the 1 MB maximum size")
    if not raw:
        raise ValueError("File is empty")

    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise ValueError("File is not valid UTF-8") from exc

    # A single-column CSV has no delimiter to detect and is valid. When a
    # delimiter is present, it must be a comma; reject semicolon, tab, pipe,
    # and other commonly used delimiters before processing the rows.
    # Exclude the count footer from delimiter detection. The footer is not a
    # CSV data row and can otherwise make Sniffer fail for files such as:
    #   vrm;id
    #   WM68USD;1
    #   count=1
    sample_lines = [
        line
        for line in text.splitlines()
        if line.strip() and not line.strip().lower().startswith("count=")
    ]
    delimiter_sample = "\n".join(sample_lines)
    try:
        detected_dialect = csv.Sniffer().sniff(delimiter_sample, delimiters=",;\t|")
    except csv.Error:
        detected_dialect = None
    if detected_dialect is not None and detected_dialect.delimiter != ",":
        raise ValueError(
            f"Invalid delimiter {detected_dialect.delimiter!r}; files must use comma (,) as the delimiter"
        )

    try:
        # No detected delimiter is valid for a single-column CSV. Use the
        # standard comma-based Excel dialect as the parser fallback.
        parser_dialect = detected_dialect or csv.excel
        rows = list(csv.reader(io.StringIO(text, newline=""), dialect=parser_dialect, strict=True))
    except csv.Error as exc:
        raise ValueError(f"Malformed CSV: {exc}") from exc

    if not rows or not any(cell.strip() for cell in rows[0]):
        raise ValueError("File is empty")
    if not rows[0] or rows[0][0].strip().lower() != "vrm":
        raise ValueError("First column in the header row must be named vrm")
    if len(rows) < 3:
        raise ValueError("File must contain a header, at least one record, and a count footer")

    footer = rows[-1]
    if len(footer) != 1 or not footer[0].strip().lower().startswith("count="):
        raise ValueError("Last row must contain a count=N footer")
    try:
        expected_count = int(footer[0].split("=", 1)[1].strip())
    except (IndexError, ValueError) as exc:
        raise ValueError("Count footer must be in the form count=N") from exc

    data_rows = rows[1:-1]
    # Additional columns are allowed for client metadata but are ignored.
    # Only the first column, corresponding to the vrm header, is processed.
    if any(not row for row in data_rows):
        raise ValueError("Each record must contain a VRM in the first column")

    vrms = [row[0].strip() for row in data_rows]
    if any(not vrm for vrm in vrms):
        raise ValueError("VRM values must not be empty")
    if expected_count != len(vrms):
        raise ValueError(f"Footer count mismatch: expected {expected_count}, found {len(vrms)}")


def extract_validated_vrms(raw: bytes) -> list[str]:
    """Extract first-column VRMs after ``validate_input_csv`` succeeds."""
    text = raw.decode("utf-8")
    rows = list(csv.reader(io.StringIO(text, newline="")))
    return [row[0].strip() for row in rows[1:-1]]


def output_name(client: str, filename: str, completed_at: datetime) -> str:
    source = PurePosixPath(filename)
    stem = source.stem
    stamp = utc_timestamp(completed_at)
    output = f"{READ_DIRECTORY}/{client}/{stem}_{stamp}.csv"
    return output


def write_flag(
    container,
    client: str,
    filename: str,
    status: str,
    flag_metrics: dict,
) -> None:
    """Write the flag matching status."""
    suffixes = {
        "SUCCESS": "success",
        "PARTIAL": "partial",
        "FAILED": "fail",
    }
    try:
        suffix = suffixes[status.upper()]
    except KeyError as exc:
        raise ValueError(f"Unsupported flag status: {status}") from exc

    stem = PurePosixPath(filename).stem
    flag_name = f"{READ_DIRECTORY}/{client}/{stem}_{suffix}.flg"
    container.upload_blob(
        name=flag_name,
        data=(json.dumps(flag_metrics, indent=2) + "\n").encode("utf-8"),
        overwrite=True,
    )


def metrics(
    status: str,
    reason: str,
    processed: int,
    successes: int,
    partial_failures: int,
    started: float,
    completed_at: datetime,
) -> dict:
    return {
        "status": status,
        "reason": reason,
        "total_records_processed": processed,
        "total_successes": successes,
        "total_partial_failures": partial_failures,
        "process_timestamp_utc": completed_at.isoformat().replace("+00:00", "Z"),
        "process_duration": round(monotonic() - started, 3),
    }


class CriticalApiFailure(RuntimeError):
    """Raised when the insurance API cannot support file processing."""


def flatten_payload(value: object, prefix: str = "") -> dict[str, str]:
    """Flatten nested payload dictionaries into underscore-separated fields."""
    flattened: dict[str, str] = {}

    if isinstance(value, dict):
        for key, nested_value in value.items():
            # named_drivers is a grouping object. Its child keys already
            # identify the driver, so omit named_drivers from the column name.
            child_prefix = str(key) if not prefix or prefix == "named_drivers" else f"{prefix}_{key}"
            if prefix == "named_drivers":
                child_prefix = str(key)
            flattened.update(flatten_payload(nested_value, child_prefix))
    elif isinstance(value, list):
        for index, nested_value in enumerate(value, start=1):
            child_prefix = f"{prefix}_{index}" if prefix else str(index)
            flattened.update(flatten_payload(nested_value, child_prefix))
    else:
        flattened[prefix] = "" if value is None else str(value)

    return flattened


def call_insurance_api(vrm: str) -> dict[str, str]:
    """Call the API and return base fields plus flattened payload fields."""
    if not INSURANCE_API_URL:
        raise CriticalApiFailure("INSURANCE_API_URL is not configured")

    try:
        response = requests.post(
            INSURANCE_API_URL,
            json={"vrm": vrm},
            timeout=INSURANCE_API_TIMEOUT_SECONDS,
        )
    except requests.RequestException as exc:
        raise CriticalApiFailure(f"Insurance API request failed: {exc}") from exc

    status_code = response.status_code
    if 500 <= status_code <= 599:
        raise CriticalApiFailure(f"Insurance API returned HTTP {status_code}")

    if 400 <= status_code <= 499:
        try:
            payload = response.json()
        except ValueError:
            payload = None

        if isinstance(payload, dict) and payload.get("detail") is not None:
            message = str(payload["detail"])
        else:
            message = response.text.strip() or f"HTTP {status_code}"
    elif status_code == 200:
        message = "OK"
    else:
        message = response.text.strip() or f"HTTP {status_code}"

    result = {
        "vrm": vrm,
        "api_status_code": str(status_code),
        "api_status_message": message,
    }

    if status_code == 200:
        try:
            response_body = response.json()
        except ValueError as exc:
            raise CriticalApiFailure("Insurance API returned invalid JSON for HTTP 200") from exc

        payload = response_body.get("payload") if isinstance(response_body, dict) else None
        if isinstance(payload, list) and payload and isinstance(payload[0], dict):
            result.update(flatten_payload(payload[0]))

    return result


def build_output_csv(rows: list[dict[str, str]]) -> bytes:
    output = io.StringIO(newline="")
    output_fields = list(BASE_OUTPUT_FIELDS) + list(PAYLOAD_OUTPUT_FIELDS)
    for row in rows:
        for field in row:
            if field not in output_fields:
                output_fields.append(field)

    writer = csv.DictWriter(output, fieldnames=output_fields, lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    return output.getvalue().encode("utf-8")


@app.function_name(name="ProcessClientCsv")
@app.blob_trigger(
    arg_name="input_blob",
    path=f"{STORAGE_CONTAINER_NAME}/{LANDING_DIRECTORY}/{{client}}/{{filename}}",
    connection="AzureWebJobsStorage",
)
def process_client_csv(input_blob: func.InputStream) -> None:
    started = monotonic()
    blob_name = input_blob.name
    completed_at = utc_now()

    storage = BlobServiceClient.from_connection_string(os.environ["AzureWebJobsStorage"])
    container = storage.get_container_client(STORAGE_CONTAINER_NAME)

    try:
        client, filename = get_client_and_filename(blob_name)
        result_blob_name = output_name(client, filename, completed_at)
        if not filename.lower().endswith(".csv"):
            raise ValueError("Only files with a .csv extension can be processed")
        raw = input_blob.read()
        validate_input_csv(raw)
        vrms = extract_validated_vrms(raw)
        record_count = len(vrms)
    except (ValueError, UnicodeError) as exc:
        client = locals().get("client", "unknown")
        filename = locals().get("filename", PurePosixPath(blob_name).name)
        flag = metrics(
            status="FAILED",
            reason=str(exc),
            processed=0,
            successes=0,
            partial_failures=0,
            started=started,
            completed_at=utc_now(),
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
        flag = metrics(
            status="FAILED",
            reason=str(exc),
            processed=len(api_rows),
            successes=successes,
            partial_failures=partial_failures,
            started=started,
            completed_at=utc_now(),
        )
        write_flag(container, client, filename, "FAILED", flag)
        logging.error("Critical API failure for %s: %s", blob_name, exc)
        return

    status = "SUCCESS" if partial_failures == 0 else "PARTIAL"
    reason = "None" if status == "SUCCESS" else "One or more records failed validation or API processing"
    result_blob_name = output_name(client, filename, utc_now())
    container.upload_blob(name=result_blob_name, data=build_output_csv(api_rows), overwrite=True)
    flag = metrics(
        status=status,
        reason=reason,
        processed=record_count,
        successes=successes,
        partial_failures=partial_failures,
        started=started,
        completed_at=utc_now(),
    )
    write_flag(container, client, filename, status, flag)
    container.delete_blob(relative_blob_name(blob_name))
    logging.info("Insurance API processing completed for %s: %s", blob_name, flag)
