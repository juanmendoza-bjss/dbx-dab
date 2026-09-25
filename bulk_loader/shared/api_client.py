import json

import requests

from .config import INSURANCE_API_TIMEOUT_SECONDS, INSURANCE_API_URL


class CriticalApiFailure(RuntimeError):
    """Raised when the insurance API cannot support file processing."""


def flatten_payload(value: object, prefix: str = "") -> dict[str, str]:
    flattened: dict[str, str] = {}
    if isinstance(value, dict):
        for key, nested_value in value.items():
            child_prefix = str(key) if not prefix or prefix == "named_drivers" else f"{prefix}_{key}"
            if prefix == "named_drivers":
                child_prefix = str(key)
            flattened.update(flatten_payload(nested_value, child_prefix))
    elif isinstance(value, list):
        for index, nested_value in enumerate(value, start=1):
            flattened.update(flatten_payload(nested_value, f"{prefix}_{index}" if prefix else str(index)))
    else:
        flattened[prefix] = "" if value is None else str(value)
    return flattened


def call_insurance_api(vrm: str) -> dict[str, str]:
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
            body = response.json()
        except ValueError:
            body = None
        message = str(body["detail"]) if isinstance(body, dict) and body.get("detail") is not None else response.text.strip() or f"HTTP {status_code}"
    elif status_code == 200:
        message = "OK"
    else:
        message = response.text.strip() or f"HTTP {status_code}"

    row = {"vrm": vrm, "api_status_code": str(status_code), "api_status_message": message}
    if status_code == 200:
        try:
            payload = response.json()
        except (ValueError, json.JSONDecodeError) as exc:
            raise CriticalApiFailure("Insurance API returned invalid JSON for HTTP 200") from exc
        payload_items = payload.get("payload") if isinstance(payload, dict) else None
        if isinstance(payload_items, list) and payload_items and isinstance(payload_items[0], dict):
            row.update(flatten_payload(payload_items[0]))
    return row
