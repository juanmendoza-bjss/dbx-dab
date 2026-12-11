"""Regression tests for the existing clean-file processing behaviour."""

from unittest.mock import ANY, Mock, patch

import pytest
from azure.core.exceptions import AzureError

from blueprints.file_processing import process_client_csv
from shared.api_client import CriticalApiFailure
from shared.config import OUTBOUND_BLOB_TAGS


def _storage_client(container_client):
    storage_client = Mock()
    storage_client.get_container_client.return_value = container_client
    return storage_client


def test_clean_file_creates_output_flag_and_deletes_input(
    queue_message, clean_queue_message, valid_csv_bytes
):
    container_client = Mock()
    container_client.download_blob.return_value.readall.return_value = valid_csv_bytes
    api_row = {
        "vrm": "AB12CDE",
        "api_status_code": "200",
        "api_status_message": "OK",
    }

    with (
        patch("blueprints.file_processing.create_blob_service_client", return_value=_storage_client(container_client)),
        patch("blueprints.file_processing.validate_input_csv") as validate_csv,
        patch("blueprints.file_processing.extract_validated_vrms", return_value=["AB12CDE"]),
        patch("blueprints.file_processing.call_insurance_api", return_value=[api_row]) as call_api,
        patch("blueprints.file_processing.output_name", return_value="outbound/result.csv"),
        patch("blueprints.file_processing.write_flag") as write_flag,
    ):
        process_client_csv(queue_message(clean_queue_message))

    validate_csv.assert_called_once_with(valid_csv_bytes, "client1_valid_file.csv")
    call_api.assert_called_once_with("AB12CDE", "client1")
    container_client.upload_blob.assert_any_call(
        name="outbound/result.csv",
        data=ANY,
        overwrite=True,
        tags=OUTBOUND_BLOB_TAGS,
    )
    write_flag.assert_called_once()
    container_client.delete_blob.assert_called_once_with(
        "client1/client1_valid_file.csv"
    )


def test_one_vrm_with_multiple_policies_writes_one_output_row_per_policy(
    queue_message, clean_queue_message, valid_csv_bytes
):
    container_client = Mock()
    container_client.download_blob.return_value.readall.return_value = valid_csv_bytes
    policy_rows = [
        {
            "vrm": "AB12CDE",
            "api_status_code": "200",
            "api_status_message": "OK",
            "policy_nbr": "POLICY001",
        },
        {
            "vrm": "AB12CDE",
            "api_status_code": "200",
            "api_status_message": "OK",
            "policy_nbr": "POLICY002",
        },
    ]

    with (
        patch(
            "blueprints.file_processing.create_blob_service_client",
            return_value=_storage_client(container_client),
        ),
        patch(
            "blueprints.file_processing.extract_validated_vrms",
            return_value=["AB12CDE"],
        ),
        patch(
            "blueprints.file_processing.call_insurance_api",
            return_value=policy_rows,
        ) as call_api,
        patch("blueprints.file_processing.output_name", return_value="outbound/result.csv"),
        patch("blueprints.file_processing.build_output_csv") as build_csv,
        patch("blueprints.file_processing.write_flag") as write_flag,
    ):
        process_client_csv(queue_message(clean_queue_message))

    call_api.assert_called_once_with("AB12CDE", "client1")
    build_csv.assert_called_once_with(policy_rows)
    assert write_flag.call_args.args[4]["total_records_processed"] == 1
    assert write_flag.call_args.args[4]["total_successes"] == 1
    assert write_flag.call_args.args[4]["total_partial_failures"] == 0


def test_clean_file_reads_ready_to_process_blob_and_writes_to_source_container(
    queue_message, valid_csv_bytes
):
    source_container = Mock(name="source_container")
    processing_container = Mock(name="processing_container")
    processing_container.download_blob.return_value.readall.return_value = valid_csv_bytes
    storage_client = Mock()
    storage_client.get_container_client.side_effect = [
        source_container,
        processing_container,
    ]
    message = {
        "source_container": "client1",
        "source_blob_name": "inbound/client1_valid_file.csv",
        "processing_container": "readytoprocess",
        "processing_blob_name": "client1/client1_valid_file.csv",
        "filename": "client1_valid_file.csv",
        "source_blob_uri": (
            "https://tpidevsa.blob.core.windows.net/"
            "client1/inbound/client1_valid_file.csv"
        ),
        "scan_decision": "CLEAN",
    }
    api_row = {
        "vrm": "AB12CDE",
        "api_status_code": "200",
        "api_status_message": "OK",
    }

    with (
        patch(
            "blueprints.file_processing.create_blob_service_client",
            return_value=storage_client,
        ),
        patch(
            "blueprints.file_processing.extract_validated_vrms",
            return_value=["AB12CDE"],
        ),
        patch("blueprints.file_processing.call_insurance_api", return_value=[api_row]),
        patch("blueprints.file_processing.output_name", return_value="outbound/result.csv"),
        patch("blueprints.file_processing.write_flag") as write_flag,
    ):
        process_client_csv(queue_message(message))

    processing_container.download_blob.assert_called_once_with(
        "client1/client1_valid_file.csv"
    )
    source_container.upload_blob.assert_called_once_with(
        name="outbound/result.csv",
        data=ANY,
        overwrite=True,
        tags=OUTBOUND_BLOB_TAGS,
    )
    write_flag.assert_called_once()
    assert write_flag.call_args.args[0] is source_container
    processing_container.delete_blob.assert_called_once_with(
        "client1/client1_valid_file.csv"
    )


def test_clean_file_does_not_read_source_inbound_blob(
    queue_message, valid_csv_bytes
):
    source_container = Mock(name="source_container")
    processing_container = Mock(name="processing_container")
    processing_container.download_blob.return_value.readall.return_value = valid_csv_bytes
    storage_client = Mock()
    storage_client.get_container_client.side_effect = [
        source_container,
        processing_container,
    ]
    message = {
        "source_container": "client1",
        "source_blob_name": "inbound/client1_valid_file.csv",
        "processing_container": "readytoprocess",
        "processing_blob_name": "client1/client1_valid_file.csv",
        "filename": "client1_valid_file.csv",
        "source_blob_uri": (
            "https://tpidevsa.blob.core.windows.net/"
            "client1/inbound/client1_valid_file.csv"
        ),
        "scan_decision": "CLEAN",
    }

    with (
        patch(
            "blueprints.file_processing.create_blob_service_client",
            return_value=storage_client,
        ),
        patch(
            "blueprints.file_processing.extract_validated_vrms",
            return_value=["AB12CDE"],
        ),
        patch(
            "blueprints.file_processing.call_insurance_api",
            return_value=[
                {
                    "vrm": "AB12CDE",
                    "api_status_code": "200",
                    "api_status_message": "OK",
                }
            ],
        ),
        patch("blueprints.file_processing.output_name", return_value="outbound/result.csv"),
        patch("blueprints.file_processing.write_flag"),
    ):
        process_client_csv(queue_message(message))

    source_container.download_blob.assert_not_called()


def test_invalid_csv_writes_failed_flag_and_does_not_call_api(
    queue_message, clean_queue_message
):
    container_client = Mock()
    container_client.download_blob.return_value.readall.return_value = b"not a valid csv"

    with (
        patch("blueprints.file_processing.create_blob_service_client", return_value=_storage_client(container_client)),
        patch(
            "blueprints.file_processing.validate_input_csv",
            side_effect=ValueError("Invalid delimiter")
        ),
        patch("blueprints.file_processing.call_insurance_api") as call_api,
        patch("blueprints.file_processing.write_flag") as write_flag,
    ):
        process_client_csv(queue_message(clean_queue_message))

    assert write_flag.call_args.args[3] == "FAILED"
    assert "Invalid delimiter" in write_flag.call_args.args[4]["reason"]
    call_api.assert_not_called()
    container_client.upload_blob.assert_not_called()
    container_client.delete_blob.assert_not_called()


def test_clean_file_with_record_failure_writes_partial_flag(
    queue_message, clean_queue_message, valid_csv_bytes
):
    container_client = Mock()
    container_client.download_blob.return_value.readall.return_value = valid_csv_bytes
    api_row = {
        "vrm": "AB12CDE",
        "api_status_code": "404",
        "api_status_message": "No insurance record found",
    }

    with (
        patch("blueprints.file_processing.create_blob_service_client", return_value=_storage_client(container_client)),
        patch("blueprints.file_processing.call_insurance_api", return_value=[api_row]),
        patch("blueprints.file_processing.output_name", return_value="outbound/result.csv"),
        patch("blueprints.file_processing.write_flag") as write_flag,
    ):
        process_client_csv(queue_message(clean_queue_message))

    assert write_flag.call_args.args[3] == "PARTIAL"
    container_client.delete_blob.assert_called_once()


def test_critical_api_failure_writes_failed_flag_without_output(
    queue_message, clean_queue_message, valid_csv_bytes
):
    container_client = Mock()
    container_client.download_blob.return_value.readall.return_value = valid_csv_bytes

    with (
        patch("blueprints.file_processing.create_blob_service_client", return_value=_storage_client(container_client)),
        patch(
            "blueprints.file_processing.call_insurance_api",
            side_effect=CriticalApiFailure("API unavailable"),
        ),
        patch("blueprints.file_processing.write_flag") as write_flag,
    ):
        process_client_csv(queue_message(clean_queue_message))

    assert write_flag.call_args.args[3] == "FAILED"
    container_client.upload_blob.assert_not_called()
    container_client.delete_blob.assert_not_called()


def test_output_storage_failure_is_propagated(
    queue_message, clean_queue_message, valid_csv_bytes
):
    container_client = Mock()
    container_client.download_blob.return_value.readall.return_value = valid_csv_bytes
    container_client.upload_blob.side_effect = AzureError("output storage unavailable")

    with (
        patch("blueprints.file_processing.create_blob_service_client", return_value=_storage_client(container_client)),
        patch(
            "blueprints.file_processing.call_insurance_api",
            return_value=[
                {
                    "vrm": "AB12CDE",
                    "api_status_code": "200",
                    "api_status_message": "OK",
                }
            ],
        ),
    ):
        with pytest.raises(AzureError, match="output storage unavailable"):
            process_client_csv(queue_message(clean_queue_message))

    container_client.delete_blob.assert_not_called()


def test_flag_storage_failure_is_propagated(
    queue_message, clean_queue_message, valid_csv_bytes
):
    container_client = Mock()
    container_client.download_blob.return_value.readall.return_value = valid_csv_bytes

    with (
        patch("blueprints.file_processing.create_blob_service_client", return_value=_storage_client(container_client)),
        patch(
            "blueprints.file_processing.call_insurance_api",
            return_value=[
                {
                    "vrm": "AB12CDE",
                    "api_status_code": "200",
                    "api_status_message": "OK",
                }
            ],
        ),
        patch(
            "blueprints.file_processing.write_flag",
            side_effect=AzureError("flag storage unavailable"),
        ),
    ):
        with pytest.raises(AzureError, match="flag storage unavailable"):
            process_client_csv(queue_message(clean_queue_message))

    container_client.delete_blob.assert_not_called()


def test_multiple_successful_records_write_success_metrics(
    queue_message, clean_queue_message
):
    raw_csv = b"vrm\nAB12CDE\nCK68ZDD\ncount=2\n"
    container_client = Mock()
    container_client.download_blob.return_value.readall.return_value = raw_csv
    api_rows = [
        [{"vrm": "AB12CDE", "api_status_code": "200", "api_status_message": "OK"}],
        [{"vrm": "CK68ZDD", "api_status_code": "200", "api_status_message": "OK"}],
    ]

    with (
        patch("blueprints.file_processing.create_blob_service_client", return_value=_storage_client(container_client)),
        patch("blueprints.file_processing.extract_validated_vrms", return_value=["AB12CDE", "CK68ZDD"]),
        patch("blueprints.file_processing.call_insurance_api", side_effect=api_rows),
        patch("blueprints.file_processing.write_flag") as write_flag,
    ):
        process_client_csv(queue_message(clean_queue_message))

    flag = write_flag.call_args.args[4]
    assert write_flag.call_args.args[3] == "SUCCESS"
    assert flag["total_records_processed"] == 2
    assert flag["total_successes"] == 2
    assert flag["total_partial_failures"] == 0
    assert flag["reason"] == "None"
    container_client.delete_blob.assert_called_once()


def test_mixed_api_results_write_partial_metrics(
    queue_message, clean_queue_message
):
    raw_csv = b"vrm\nAB12CDE\nCK68ZDD\ncount=2\n"
    container_client = Mock()
    container_client.download_blob.return_value.readall.return_value = raw_csv
    api_rows = [
        [{"vrm": "AB12CDE", "api_status_code": "200", "api_status_message": "OK"}],
        [{
            "vrm": "CK68ZDD",
            "api_status_code": "404",
            "api_status_message": "No insurance record found",
        }],
    ]

    with (
        patch("blueprints.file_processing.create_blob_service_client", return_value=_storage_client(container_client)),
        patch("blueprints.file_processing.extract_validated_vrms", return_value=["AB12CDE", "CK68ZDD"]),
        patch("blueprints.file_processing.call_insurance_api", side_effect=api_rows),
        patch("blueprints.file_processing.write_flag") as write_flag,
    ):
        process_client_csv(queue_message(clean_queue_message))

    flag = write_flag.call_args.args[4]
    assert write_flag.call_args.args[3] == "PARTIAL"
    assert flag["total_records_processed"] == 2
    assert flag["total_successes"] == 1
    assert flag["total_partial_failures"] == 1
    container_client.delete_blob.assert_called_once()


def test_critical_api_failure_after_progress_writes_failed_metrics(
    queue_message, clean_queue_message
):
    raw_csv = b"vrm\nAB12CDE\nCK68ZDD\ncount=2\n"
    container_client = Mock()
    container_client.download_blob.return_value.readall.return_value = raw_csv
    successful_row = {
        "vrm": "AB12CDE",
        "api_status_code": "200",
        "api_status_message": "OK",
    }

    with (
        patch("blueprints.file_processing.create_blob_service_client", return_value=_storage_client(container_client)),
        patch("blueprints.file_processing.extract_validated_vrms", return_value=["AB12CDE", "CK68ZDD"]),
        patch(
            "blueprints.file_processing.call_insurance_api",
            side_effect=[[successful_row], CriticalApiFailure("API unavailable")],
        ),
        patch("blueprints.file_processing.write_flag") as write_flag,
    ):
        process_client_csv(queue_message(clean_queue_message))

    flag = write_flag.call_args.args[4]
    assert write_flag.call_args.args[3] == "FAILED"
    assert flag["total_records_processed"] == 1
    assert flag["total_successes"] == 1
    assert flag["total_partial_failures"] == 0
    assert "API unavailable" in flag["reason"]
    container_client.delete_blob.assert_not_called()
    container_client.upload_blob.assert_not_called()


def test_malformed_queue_message_is_rejected_without_storage_access():
    queue_message = Mock()
    queue_message.get_body.return_value = b"not-json"

    with patch("blueprints.file_processing.create_blob_service_client") as create_storage:
        with pytest.raises(ValueError):
            process_client_csv(queue_message)

    create_storage.assert_not_called()


def test_incomplete_queue_message_is_rejected_without_storage_access(queue_message):
    incomplete_message = {
        "source_container": "client1",
        "scan_result": "No threats found",
    }

    with (
            patch("blueprints.file_processing.create_blob_service_client") as create_storage,
        patch("blueprints.file_processing.write_flag") as write_flag,
    ):
        with pytest.raises(
            ValueError,
            match="missing source_blob_uri",
        ):
            process_client_csv(queue_message(incomplete_message))

    create_storage.assert_not_called()
    write_flag.assert_not_called()


def test_queue_message_requires_source_blob_uri(queue_message):
    message = {
        "source_container": "client1",
        "source_blob_name": "inbound/client1_valid_file.csv",
        "processing_container": "readytoprocess",
        "processing_blob_name": "client1/client1_valid_file.csv",
        "filename": "client1_valid_file.csv",
        "scan_decision": "CLEAN",
    }

    with patch("blueprints.file_processing.create_blob_service_client") as create_storage:
        with pytest.raises(ValueError, match="source_blob_uri"):
            process_client_csv(queue_message(message))

    create_storage.assert_not_called()


def test_queue_message_requires_scan_decision(queue_message):
    message = {
        "source_container": "client1",
        "source_blob_name": "inbound/client1_valid_file.csv",
        "processing_container": "readytoprocess",
        "processing_blob_name": "client1/client1_valid_file.csv",
        "filename": "client1_valid_file.csv",
        "source_blob_uri": (
            "https://tpidevsa.blob.core.windows.net/"
            "client1/inbound/client1_valid_file.csv"
        ),
    }

    with patch("blueprints.file_processing.create_blob_service_client") as create_storage:
        with pytest.raises(ValueError, match="scan_decision"):
            process_client_csv(queue_message(message))

    create_storage.assert_not_called()


def test_queue_message_rejects_source_uri_path_mismatch(queue_message):
    message = {
        "source_container": "client1",
        "source_blob_name": "inbound/client1_valid_file.csv",
        "processing_container": "readytoprocess",
        "processing_blob_name": "client1/client1_valid_file.csv",
        "filename": "client1_valid_file.csv",
        "source_blob_uri": (
            "https://tpidevsa.blob.core.windows.net/"
            "client1/inbound/different_file.csv"
        ),
        "scan_decision": "CLEAN",
    }

    with patch("blueprints.file_processing.create_blob_service_client") as create_storage:
        with pytest.raises(ValueError, match="do not match source_blob_uri"):
            process_client_csv(queue_message(message))

    create_storage.assert_not_called()


def test_unexpected_storage_failure_is_propagated(
    queue_message, clean_queue_message
):
    storage_error = AzureError("storage service unavailable")

    with patch(
        "blueprints.file_processing.create_blob_service_client",
        side_effect=storage_error,
    ):
        with pytest.raises(AzureError, match="storage service unavailable"):
            process_client_csv(queue_message(clean_queue_message))


def test_non_clean_scan_message_writes_failed_flag_without_blob_or_api_calls(
    queue_message
):
    non_clean_message = {
        "source_container": "client1",
        "source_blob_name": "inbound/client1_infected_file.csv",
        "processing_container": "readytoprocess",
        "processing_blob_name": "client1/client1_infected_file.csv",
        "filename": "client1_infected_file.csv",
        "source_blob_uri": (
            "https://tpidevsa.blob.core.windows.net/"
            "client1/inbound/client1_infected_file.csv"
        ),
        "scan_result": "Malicious",
        "scan_decision": "INFECTED",
        "scan_details": {"malwareNamesFound": ["Test.Malware"]},
    }
    source_container = Mock(name="source_container")
    processing_container = Mock(name="processing_container")
    storage_client = Mock()
    storage_client.get_container_client.side_effect = [
        source_container,
        processing_container,
    ]

    with (
        patch(
            "blueprints.file_processing.create_blob_service_client",
            return_value=storage_client,
        ),
        patch("blueprints.file_processing.call_insurance_api") as call_api,
        patch("blueprints.file_processing.write_flag") as write_flag,
    ):
        process_client_csv(queue_message(non_clean_message))

    source_container.download_blob.assert_not_called()
    processing_container.download_blob.assert_not_called()
    call_api.assert_not_called()
    write_flag.assert_called_once()
    assert write_flag.call_args.args[0] is source_container
    assert write_flag.call_args.args[3] == "FAILED"
    assert "Malicious" in write_flag.call_args.args[4]["reason"]


def test_scan_failure_message_writes_source_flag_without_ready_file_access(
    queue_message,
):
    scan_failure_message = {
        "source_container": "client1",
        "source_blob_name": "inbound/client1_unscanned_file.csv",
        "processing_container": "readytoprocess",
        "processing_blob_name": "client1/client1_unscanned_file.csv",
        "filename": "client1_unscanned_file.csv",
        "source_blob_uri": (
            "https://tpidevsa.blob.core.windows.net/"
            "client1/inbound/client1_unscanned_file.csv"
        ),
        "scan_result": "Not scanned",
        "scan_decision": "SCAN_FAILED",
        "scan_details": {"notScannedReason": "File too large"},
    }
    source_container = Mock(name="source_container")
    processing_container = Mock(name="processing_container")
    storage_client = Mock()
    storage_client.get_container_client.side_effect = [
        source_container,
        processing_container,
    ]

    with (
        patch(
            "blueprints.file_processing.create_blob_service_client",
            return_value=storage_client,
        ),
        patch("blueprints.file_processing.call_insurance_api") as call_api,
        patch("blueprints.file_processing.write_flag") as write_flag,
    ):
        process_client_csv(queue_message(scan_failure_message))

    source_container.download_blob.assert_not_called()
    processing_container.download_blob.assert_not_called()
    call_api.assert_not_called()
    write_flag.assert_called_once()
    assert write_flag.call_args.args[0] is source_container
    assert write_flag.call_args.args[3] == "FAILED"
    assert "Not scanned" in write_flag.call_args.args[4]["reason"]
