from unittest.mock import Mock

import pytest

from insurance_etl.audit.sanitization import UnityCatalogSanitizationStore


def make_spark_with_summary(
    summary: dict[str, int] | None = None,
) -> Mock:
    spark = Mock()
    table = Mock()
    filtered_table = Mock()
    aggregated_table = Mock()
    aggregated_table.first.return_value = summary or {
        "records": 0,
        "vrm_sanitized_count": 0,
        "policy_nbr_sanitized_count": 0,
    }
    filtered_table.agg.return_value = aggregated_table
    table.filter.return_value = filtered_table
    spark.table.return_value = table
    return spark


def test_ensure_table_uses_configured_identifier() -> None:
    spark = make_spark_with_summary()
    table_name = "control.tpi_landing.insurance_cosmos_sanitizations"

    UnityCatalogSanitizationStore(
        spark,
        table_name,
    ).ensure_table()

    sql_call = spark.sql.call_args
    sql = sql_call.args[0]

    assert "CREATE TABLE IF NOT EXISTS IDENTIFIER(:table_name)" in sql
    assert sql_call.kwargs["args"] == {
        "table_name": table_name,
    }

    for column in (
        "run_id STRING NOT NULL",
        "document_id STRING NOT NULL",
        "original_vrm STRING",
        "sanitized_vrm STRING",
        "original_policy_nbr STRING",
        "sanitized_policy_nbr STRING",
        "created_on TIMESTAMP NOT NULL",
    ):
        assert column in sql


def test_record_documents_filters_non_sanitized_rows() -> None:
    pytest.importorskip("pyspark.sql")

    spark = make_spark_with_summary()
    documents = Mock()
    filtered_documents = Mock()
    selected_documents = Mock()
    documents.filter.return_value = filtered_documents
    filtered_documents.select.return_value = selected_documents

    UnityCatalogSanitizationStore(
        spark,
        "control.sanitizations",
    ).record_documents(
        documents,
        run_id="run-123",
    )

    documents.filter.assert_called_once()
    filtered_documents.select.assert_called_once()


def test_record_documents_selects_expected_columns() -> None:
    pytest.importorskip("pyspark.sql")

    spark = make_spark_with_summary()
    documents = Mock()
    filtered_documents = Mock()
    selected_documents = Mock()
    documents.filter.return_value = filtered_documents
    filtered_documents.select.return_value = selected_documents

    UnityCatalogSanitizationStore(
        spark,
        "control.sanitizations",
    ).record_documents(
        documents,
        run_id="run-123",
    )

    selected_columns = filtered_documents.select.call_args.args
    selected_string_columns = {
        column
        for column in selected_columns
        if isinstance(column, str)
    }

    assert selected_string_columns == {
        "document_id",
        "original_vrm",
        "sanitized_vrm",
        "original_policy_nbr",
        "sanitized_policy_nbr",
    }
    assert len(selected_columns) == 7


def test_record_documents_does_not_write_cosmos_metadata() -> None:
    pytest.importorskip("pyspark.sql")

    spark = make_spark_with_summary()
    documents = Mock()
    filtered_documents = Mock()
    selected_documents = Mock()
    documents.filter.return_value = filtered_documents
    filtered_documents.select.return_value = selected_documents

    UnityCatalogSanitizationStore(
        spark,
        "control.sanitizations",
    ).record_documents(
        documents,
        run_id="run-123",
    )

    selected_columns = filtered_documents.select.call_args.args
    selected_string_columns = {
        column
        for column in selected_columns
        if isinstance(column, str)
    }

    assert "document_json" not in selected_string_columns
    assert "source_watermark" not in selected_string_columns


def test_record_documents_appends_to_configured_table() -> None:
    pytest.importorskip("pyspark.sql")

    spark = make_spark_with_summary()
    documents = Mock()
    filtered_documents = Mock()
    selected_documents = Mock()
    documents.filter.return_value = filtered_documents
    filtered_documents.select.return_value = selected_documents

    table_name = "control.sanitizations"
    UnityCatalogSanitizationStore(
        spark,
        table_name,
    ).record_documents(
        documents,
        run_id="run-123",
    )

    selected_documents.write.mode.assert_called_once_with("append")
    selected_documents.write.mode.return_value.saveAsTable.assert_called_once_with(
        table_name
    )


def test_record_documents_returns_sanitization_summary() -> None:
    pytest.importorskip("pyspark.sql")

    spark = make_spark_with_summary({
        "records": 3,
        "vrm_sanitized_count": 1,
        "policy_nbr_sanitized_count": 2,
    })
    documents = Mock()
    filtered_documents = Mock()
    selected_documents = Mock()
    documents.filter.return_value = filtered_documents
    filtered_documents.select.return_value = selected_documents

    summary = UnityCatalogSanitizationStore(
        spark,
        "control.sanitizations",
    ).record_documents(
        documents,
        run_id="run-123",
    )

    assert summary == {
        "records": 3,
        "vrm_sanitized_count": 1,
        "policy_nbr_sanitized_count": 2,
    }


def test_record_documents_aggregates_summary_for_run_id() -> None:
    pytest.importorskip("pyspark.sql")

    spark = make_spark_with_summary({
        "records": 0,
        "vrm_sanitized_count": 0,
        "policy_nbr_sanitized_count": 0,
    })
    documents = Mock()
    filtered_documents = Mock()
    selected_documents = Mock()
    documents.filter.return_value = filtered_documents
    filtered_documents.select.return_value = selected_documents

    table_name = "control.sanitizations"
    UnityCatalogSanitizationStore(
        spark,
        table_name,
    ).record_documents(
        documents,
        run_id="run-123",
    )

    spark.table.assert_called_once_with(table_name)
    spark.table.return_value.filter.assert_called_once()
    spark.table.return_value.filter.return_value.agg.assert_called_once()
