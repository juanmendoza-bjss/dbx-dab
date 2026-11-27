from datetime import datetime, timezone
from unittest.mock import Mock

from insurance_etl.audit.store import UnityCatalogUploadAuditStore
from insurance_etl.config.settings import ControlTables
from insurance_etl.orchestration.setup import ensure_control_tables
from insurance_etl.shared.models import UploadMetrics


def test_audit_record_maps_all_metrics():
    spark = Mock()
    source_watermark = datetime(2026, 1, 1, tzinfo=timezone.utc)
    metrics = UploadMetrics(2, 2, 0, 4.5, 12, source_watermark)

    UnityCatalogUploadAuditStore(spark, "audit").record(
        run_id="run",
        pipeline_name="p",
        lane="lane1",
        status="SUCCEEDED",
        source_watermark=source_watermark,
        metrics=metrics,
    )

    args = spark.sql.call_args.kwargs["args"]
    assert args["attempted_rows"] == 2
    assert args["succeeded_rows"] == 2
    assert args["target_watermark"] == source_watermark
    assert args["request_charge"] == 4.5
    assert args["upload_duration_ms"] == 12


def test_setup_creates_all_control_tables(monkeypatch):
    watermark = Mock()
    audit = Mock()
    failure = Mock()
    sanitization = Mock()
    monkeypatch.setattr(
        "insurance_etl.orchestration.setup.UnityCatalogWatermarkStore", Mock(return_value=watermark)
    )
    monkeypatch.setattr(
        "insurance_etl.orchestration.setup.UnityCatalogUploadAuditStore", Mock(return_value=audit)
    )
    monkeypatch.setattr(
        "insurance_etl.orchestration.setup.UnityCatalogUploadFailureStore", Mock(return_value=failure)
    )
    monkeypatch.setattr(
        "insurance_etl.orchestration.setup.UnityCatalogSanitizationStore",
        Mock(return_value=sanitization),
    )
    control = ControlTables(
        "dev_bronze",
        "tpi_landing",
        "wm",
        "audit",
        "custom_cosmos_upload_failures",
        "custom_cosmos_sanitizations",
    )

    ensure_control_tables(Mock(), control, pipeline_name="p")

    watermark.ensure_table.assert_called_once()
    audit.ensure_table.assert_called_once()

    failure.ensure_table.assert_called_once()
    sanitization.ensure_table.assert_called_once()


def test_control_tables_exposes_sanitization_fqn():
    control = ControlTables(
        "dev_bronze",
        "tpi_landing",
        "wm",
        "audit",
        "failures",
        "sanitizations",
    )

    assert control.sanitization_fqn == (
        "dev_bronze.tpi_landing.sanitizations"
    )


def test_audit_table_creation_uses_configured_identifier():
    spark = Mock()

    UnityCatalogUploadAuditStore(spark, "control.audit").ensure_table()

    assert spark.sql.call_args.kwargs["args"] == {"table_name": "control.audit"}
    assert "CREATE TABLE IF NOT EXISTS IDENTIFIER(:table_name)" in spark.sql.call_args.args[0]
