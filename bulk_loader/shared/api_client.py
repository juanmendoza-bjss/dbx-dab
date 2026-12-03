import json

import requests
import logging 

from .config import INSURANCE_API_TIMEOUT_SECONDS, INSURANCE_API_URL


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


def call_insurance_api(vrm: str, authenticated_username: str) -> list[dict[str, str]]:
    """Call the API and return base fields plus flattened payload fields."""
    if not INSURANCE_API_URL:
        raise CriticalApiFailure("INSURANCE_API_URL is not configured")

    request_body = {"vrm": vrm}
    request_headers = {
        "Content-Type": "application/json",
        "Accept": "application/json",
        "X-Request-Source": "bulk",
        "X-Authenticated-Username": authenticated_username,
    }
    logging.info(
        "Insurance API request: method=POST url=%s headers=%s body=%s",
        INSURANCE_API_URL,
        request_headers,
        request_body,
    )

    try:
        response = requests.post(
            INSURANCE_API_URL,
            json={"vrm": vrm},
            headers = request_headers,
            timeout=INSURANCE_API_TIMEOUT_SECONDS,
        )

    except requests.RequestException as exc:
        logging.exception(
            "Insurance API request failed: url=%s vrm=%s",
            INSURANCE_API_URL,
            vrm,
        )
        raise CriticalApiFailure(f"Insurance API request failed: {exc}") from exc

    logging.info(
        "Insurance API response: status_code=%s vrm=%s",
        response.status_code,
        vrm,
    )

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

    if status_code != 200:
        message = response.text.strip() or f"HTTP {status_code}"
        return [
            {
                "vrm": vrm,
                "api_status_code": str(status_code),
                "api_status_message": message,
            }
        ]
    
    try:
        response_body = response.json()
    except (ValueError, json.JSONDecodeError) as exc:
        raise CriticalApiFailure("Insurance API returned invalid JSON for HTTP 200") from exc

    payload = (
        response_body.get("payload")
        if isinstance(response_body, dict)
        else None
    )

    if not isinstance(payload, list):
        raise CriticalApiFailure(
            "Insurance API returned an invalid payload for HTTP 200"
        )

    result: list[dict[str, str]] = []

    for policy in payload:
        if not isinstance(policy, dict):
            raise CriticalApiFailure(
                "Insurance API returned an invalid policy record"
            )

        row = {
            "vrm": vrm,
            "api_status_code": "200",
            "api_status_message": "OK",
        }

        row.update(flatten_payload(policy))
        result.append(row)

    return result
