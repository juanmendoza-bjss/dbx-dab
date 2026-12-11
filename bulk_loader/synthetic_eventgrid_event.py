import json
import uuid
from datetime import datetime, timezone

import requests


FUNCTION_URL = (
    "http://localhost:7071/runtime/webhooks/EventGrid"
    "?functionName=ProcessMalwareScanResult"
)
STORAGE_ACCOUNT = "tpidevsa"
CLIENT_CONTAINER = "testing"
BLOB_NAME = "inbound/client1_valid_file.csv"
BLOB_URI = (
    f"https://{STORAGE_ACCOUNT}.blob.core.windows.net/"
    f"{CLIENT_CONTAINER}/{BLOB_NAME}"
)
SCAN_TYPE_RESULTS = (
    "No threats found",
    "Malicious",
    "Error",
    "Not Scanned",
)

event_id = str(uuid.uuid4())
event_time = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")

event = [
    {
        "id": event_id,
        "topic": (
            "/subscriptions/local-test/"
            "resourceGroups/local-test/"
            "providers/Microsoft.EventGrid/topics/local-test"
        ),
        "subject": (
            f"storageAccounts/{STORAGE_ACCOUNT}/"
            f"containers/{CLIENT_CONTAINER}/"
            f"blobs/{BLOB_NAME}"
        ),
        "eventType": "Microsoft.Security.MalwareScanningResult",
        "eventTime": event_time,
        "data": {
            "correlationId": event_id,
            "blobUri": BLOB_URI,
            "scannedObjectUri": BLOB_URI,
            "eTag": "local-test-etag",
            "scanFinishedTimeUtc": event_time,
            "scanResultType": SCAN_TYPE_RESULTS[0],
            "scanResultDetails": None,
        },
        "dataVersion": "1",
        "metadataVersion": "1",
    }
]

headers = {
    "Content-Type": "application/json",
    "aeg-event-type": "Notification",
}

print("Sending Event Grid test event:")
print(json.dumps(event, indent=2))

try:
    response = requests.post(
        FUNCTION_URL,
        headers=headers,
        json=event,
        timeout=30,
    )

    print()
    print(f"HTTP status: {response.status_code}")
    print(f"Response body: {response.text}")

    response.raise_for_status()
    print("Event Grid test event sent successfully.")

except requests.RequestException as exc:
    print("Failed to send Event Grid test event.")
    print(f"Error: {exc}")