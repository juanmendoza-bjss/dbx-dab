"""Unit tests for the insurance API response handling."""

from unittest.mock import Mock, patch

import pytest

from shared.api_client import CriticalApiFailure, call_insurance_api


API_URL = "https://insurance-api.example.test/check"
AUTHENTICATED_USERNAME = "client1"


def api_response(payload, status_code=200):
    response = Mock()
    response.status_code = status_code
    response.json.return_value = payload
    response.text = ""
    return response


def test_successful_response_returns_one_row_for_one_policy():
    response_body = {
        "payload": [
            {
                "vrm": "AB12CDE",
                "policy_nbr": "POLICY001",
                "insurer": "Insurer A",
            }
        ]
    }

    with (
        patch("shared.api_client.INSURANCE_API_URL", API_URL),
        patch(
            "shared.api_client.requests.post",
            return_value=api_response(response_body),
        ) as post,
    ):
        rows = call_insurance_api("AB12CDE", AUTHENTICATED_USERNAME)

    assert rows == [
        {
            "api_status_code": "200",
            "api_status_message": "OK",
            "vrm": "AB12CDE",
            "policy_nbr": "POLICY001",
            "insurer": "Insurer A",
        }
    ]
    post.assert_called_once_with(
        API_URL,
        json={"vrm": "AB12CDE"},
        headers={
            "Content-Type": "application/json",
            "Accept": "application/json",
            "X-Request-Source": "bulk",
            "X-Authenticated-Username": AUTHENTICATED_USERNAME,
        },
        timeout=30.0,
    )


def test_successful_response_returns_one_row_per_policy():
    response_body = {
        "payload": [
            {
                "vrm": "AB12CDE",
                "policy_nbr": "POLICY001",
            },
            {
                "vrm": "AB12CDE",
                "policy_nbr": "POLICY002",
            },
        ]
    }

    with (
        patch("shared.api_client.INSURANCE_API_URL", API_URL),
        patch(
            "shared.api_client.requests.post",
            return_value=api_response(response_body),
        ),
    ):
        rows = call_insurance_api("AB12CDE", AUTHENTICATED_USERNAME)

    assert len(rows) == 2
    assert [row["policy_nbr"] for row in rows] == [
        "POLICY001",
        "POLICY002",
    ]
    assert all(row["vrm"] == "AB12CDE" for row in rows)
    assert all(row["api_status_code"] == "200" for row in rows)


def test_policy_nested_values_are_flattened_in_each_row():
    response_body = {
        "payload": [
            {
                "policy_nbr": "POLICY001",
                "policyholder": {
                    "name": "Jane Doe",
                    "postcode": "SW1A 1AA",
                },
                "named_drivers": {
                    "named_driver_1": {
                        "name": "John Doe",
                        "age": "42",
                    }
                },
            },
            {
                "policy_nbr": "POLICY002",
                "policyholder": {
                    "name": "Jane Doe",
                    "postcode": "SW1A 1AA",
                },
                "named_drivers": {
                    "named_driver_1": {
                        "name": "Mary Doe",
                        "age": "40",
                    }
                },
            },
        ]
    }

    with (
        patch("shared.api_client.INSURANCE_API_URL", API_URL),
        patch(
            "shared.api_client.requests.post",
            return_value=api_response(response_body),
        ),
    ):
        rows = call_insurance_api("AB12CDE", AUTHENTICATED_USERNAME)

    assert rows[0]["policyholder_name"] == "Jane Doe"
    assert rows[0]["policyholder_postcode"] == "SW1A 1AA"
    assert rows[0]["named_driver_1_name"] == "John Doe"
    assert rows[1]["named_driver_1_name"] == "Mary Doe"
    assert "named_drivers_named_driver_1_name" not in rows[0]


def test_successful_response_rejects_a_non_object_policy():
    response_body = {
        "payload": [
            "not-a-policy-object",
        ]
    }

    with (
        patch("shared.api_client.INSURANCE_API_URL", API_URL),
        patch(
            "shared.api_client.requests.post",
            return_value=api_response(response_body),
        ),
    ):
        with pytest.raises(
            CriticalApiFailure,
            match="invalid policy record",
        ):
            call_insurance_api("AB12CDE", AUTHENTICATED_USERNAME)


def test_successful_response_rejects_a_missing_payload_list():
    response_body = {
        "result": "success",
    }

    with (
        patch("shared.api_client.INSURANCE_API_URL", API_URL),
        patch(
            "shared.api_client.requests.post",
            return_value=api_response(response_body),
        ),
    ):
        with pytest.raises(
            CriticalApiFailure,
            match="invalid payload",
        ):
            call_insurance_api("AB12CDE", AUTHENTICATED_USERNAME)


def test_successful_response_with_invalid_json_is_critical():
    response = Mock(status_code=200, text="not-json")
    response.json.side_effect = ValueError("invalid JSON")

    with (
        patch("shared.api_client.INSURANCE_API_URL", API_URL),
        patch("shared.api_client.requests.post", return_value=response),
    ):
        with pytest.raises(
            CriticalApiFailure,
            match="invalid JSON for HTTP 200",
        ):
            call_insurance_api("AB12CDE", AUTHENTICATED_USERNAME)
