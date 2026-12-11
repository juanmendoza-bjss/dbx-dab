"""Publish a synthetic malware-scan event to an Azure Event Grid topic.

The script publishes to the Event Grid topic endpoint, not directly to the
Azure Function webhook or to an Event Grid subscription. Configure the topic
endpoint, topic key, and topic resource ID through environment variables.
"""

import json
import os
import sys
import uuid
from datetime import datetime, timezone

import requests


ALLOWED_SCAN_RESULTS = {
    "No threats found",
    "Malicious",
    "Error",
    "Not scanned",
}


def required_setting(name: str) -> str:
    value = os.getenv(name, "").strip()
    if not value:
        raise ValueError(f"Missing required environment variable: {name}")
    return value


def build_blob_uri() -> str:
    explicit_uri = os.getenv("EVENT_GRID_BLOB_URI", "").strip()
    if explicit_uri:
        return explicit_uri

    storage_account = required_setting("EVENT_GRID_STORAGE_ACCOUNT")
    container = required_setting("EVENT_GRID_CLIENT_CONTAINER")
    blob_name = required_setting("EVENT_GRID_BLOB_NAME")
    return (
        f"https://{storage_account}.blob.core.windows.net/"
        f"{container}/{blob_name}"
    )


def build_scan_details(scan_result: str) -> object:
    details_json = os.getenv("EVENT_GRID_SCAN_DETAILS_JSON", "").strip()
    if details_json:
        try:
            return json.loads(details_json)
        except json.JSONDecodeError as exc:
            raise ValueError(
                "EVENT_GRID_SCAN_DETAILS_JSON must contain valid JSON"
            ) from exc

    if scan_result == "Malicious":
        return {
            "malwareNamesFound": ["Synthetic.Test.Malware"],
            "sha256": "synthetic-test-sha256",
        }

    return None


def build_subject(blob_uri: str) -> str:
    marker = ".blob.core.windows.net/"
    account_and_path = blob_uri.removeprefix("https://")
    account, separator, path = account_and_path.partition(marker)
    if not separator or not account or "/" not in path:
        raise ValueError(
            "EVENT_GRID_BLOB_URI must use the Azure Blob HTTPS URI format"
        )

    container, blob_name = path.split("/", 1)
    return (
        f"storageAccounts/{account}/containers/{container}/"
        f"blobs/{blob_name}"
    )


def build_event() -> list[dict[str, object]]:
    event_id = str(uuid.uuid4())
    event_time = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    blob_uri = build_blob_uri()
    scan_result = os.getenv(
        "EVENT_GRID_SCAN_RESULT_TYPE", "No threats found"
    ).strip()

    if scan_result not in ALLOWED_SCAN_RESULTS:
        allowed = ", ".join(sorted(ALLOWED_SCAN_RESULTS))
        raise ValueError(
            f"EVENT_GRID_SCAN_RESULT_TYPE must be one of: {allowed}"
        )

    return [
        {
            "id": event_id,
            "topic": required_setting("EVENT_GRID_TOPIC_RESOURCE_ID"),
            "subject": build_subject(blob_uri),
            "eventType": "Microsoft.Security.MalwareScanningResult",
            "eventTime": event_time,
            "data": {
                "correlationId": event_id,
                "blobUri": blob_uri,
                "scannedObjectUri": blob_uri,
                "eTag": os.getenv(
                    "EVENT_GRID_BLOB_ETAG", "synthetic-test-etag"
                ),
                "scanFinishedTimeUtc": event_time,
                "scanResultType": scan_result,
                "scanResultDetails": build_scan_details(scan_result),
            },
            "dataVersion": "1",
            "metadataVersion": "1",
        }
    ]


def main() -> int:
    try:
        endpoint = required_setting("EVENT_GRID_TOPIC_ENDPOINT")
        topic_key = required_setting("EVENT_GRID_TOPIC_KEY")
        event = build_event()

        print("Publishing synthetic Event Grid event:")
        print(json.dumps(event, indent=2))

        response = requests.post(
            endpoint,
            headers={
                "Content-Type": "application/json",
                "aeg-sas-key": topic_key,
            },
            json=event,
            timeout=30,
        )

        print(f"HTTP status: {response.status_code}")
        if response.text:
            print(f"Response body: {response.text}")
        response.raise_for_status()
        print("Event Grid event published successfully.")
        return 0
    except (requests.RequestException, ValueError) as exc:
        print(f"Failed to publish Event Grid event: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
