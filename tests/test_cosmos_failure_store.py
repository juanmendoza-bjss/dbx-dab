from datetime import datetime, timezone
from unittest.mock import Mock

from insurance_etl.audit.failure_store import UnityCatalogUploadFailureStore
from insurance_etl.shared.models import CosmosUploadFailure


def make_failure() -> CosmosUploadFailure:
    return CosmosUploadFailure(
        run_id="run-123",
        document_id="ABC123-POL001",
        vrm="ABC123",
        document_json='{"id":"ABC123-POL001","vrm":"ABC123"}',
        error_message="Invalid character in document id",
        status="PENDING",
        created_on=datetime(2026, 11, 19, 12, 30, tzinfo=timezone.utc),
    )


def test_failure_record_contains_required_fields() -> None:
    failure = CosmosUploadFailure(
        run_id="run-123",
        document_id="ABC123-POL001",
        vrm="ABC123",
        document_json='{"id":"ABC123-POL001","vrm":"ABC123"}',
        error_message="Invalid character in document id",
        status="PENDING",
        created_on=datetime.now(timezone.utc),
    )

    assert failure.run_id == "run-123"
    assert failure.document_id == "ABC123-POL001"
    assert failure.vrm == "ABC123"
    assert failure.document_json == '{"id":"ABC123-POL001","vrm":"ABC123"}'
    assert failure.error_message == "Invalid character in document id"
    assert failure.status == "PENDING"
    assert failure.created_on.tzinfo == timezone.utc


def test_ensure_table_uses_configured_identifier() -> None:
    spark = Mock()
    table_name = "dev_bronze.tpi_landing.insurance_cosmos_upload_failures"

    UnityCatalogUploadFailureStore(spark, table_name).ensure_table()

    sql_call = spark.sql.call_args
    assert "CREATE TABLE IF NOT EXISTS IDENTIFIER(:table_name)" in sql_call.args[0]
    assert sql_call.kwargs["args"] == {"table_name": table_name}


def test_ensure_table_defines_failure_contract() -> None:
    spark = Mock()

    UnityCatalogUploadFailureStore(spark, "control.failures").ensure_table()

    sql = spark.sql.call_args.args[0]
    for column in (
        "run_id STRING NOT NULL",
        "document_id STRING NOT NULL",
        "vrm STRING",
        "document_json STRING NOT NULL",
        "error_message STRING NOT NULL",
        "status STRING NOT NULL",
        "created_on TIMESTAMP NOT NULL",
    ):
        assert column in sql


def test_record_inserts_all_failure_fields() -> None:
    spark = Mock()
    table_name = "dev_bronze.tpi_landing.insurance_cosmos_upload_failures"
    failure = make_failure()

    UnityCatalogUploadFailureStore(spark, table_name).record(failure=failure)

    sql_call = spark.sql.call_args
    assert "INSERT INTO IDENTIFIER(:table_name)" in sql_call.args[0]
    assert sql_call.kwargs["args"] == {
        "table_name": table_name,
        "run_id": failure.run_id,
        "document_id": failure.document_id,
        "vrm": failure.vrm,
        "document_json": failure.document_json,
        "error_message": failure.error_message,
        "status": failure.status,
        "created_on": failure.created_on,
    }
