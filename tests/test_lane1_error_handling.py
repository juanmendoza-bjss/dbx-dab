from datetime import datetime, timezone
from typing import TYPE_CHECKING, cast
from unittest.mock import Mock

import pytest

from insurance_etl.config.settings import RuntimeSettings
from insurance_etl.orchestration import lane1
from insurance_etl.shared.models import CosmosWriteError, UploadMetrics

if TYPE_CHECKING:
    from pyspark.sql import SparkSession


class SparkStub:
    class Conf:
        def set(self, *_args):
            pass

    conf = Conf()


def settings() -> RuntimeSettings:
    source = Mock()
    control = Mock(watermark_fqn="control.watermark", upload_audit_fqn="control.audit")
    cosmos = Mock()
    return RuntimeSettings("publisher", source, control, cosmos)


def test_cosmos_failure_is_audited_and_original_exception_is_raised(monkeypatch):
    watermark_store = Mock()
    watermark_store.read.return_value = datetime(2026, 1, 1, tzinfo=timezone.utc)
    audit_store = Mock()
    original = CosmosWriteError(
        "upload failed",
        UploadMetrics(attempted=2, succeeded=1, failed=1, error_message="HTTP 429"),
    )

    monkeypatch.setattr(lane1, "UnityCatalogWatermarkStore", Mock(return_value=watermark_store))
    monkeypatch.setattr(lane1, "UnityCatalogUploadAuditStore", Mock(return_value=audit_store))
    monkeypatch.setattr(lane1.IncrementalExtractor, "extract", Mock(return_value=Mock()))
    monkeypatch.setattr(lane1, "build_cosmos_documents", Mock(return_value=Mock()))
    monkeypatch.setattr(lane1.CosmosWriter, "write", Mock(side_effect=original))

    spark = cast("SparkSession", SparkStub())
    with pytest.raises(CosmosWriteError) as raised:
        lane1.run_lane1(spark, settings())

    assert raised.value is original
    audit_store.record.assert_called_once()
    assert audit_store.record.call_args.kwargs["status"] == "FAILED"
    assert "stage=write_cosmos" in audit_store.record.call_args.kwargs["metrics"].error_message


def test_audit_failure_does_not_mask_original_exception(monkeypatch):
    watermark_store = Mock()
    watermark_store.read.return_value = None
    audit_store = Mock()
    audit_store.record.side_effect = RuntimeError("audit table unavailable")
    original = RuntimeError("source unavailable")

    monkeypatch.setattr(lane1, "UnityCatalogWatermarkStore", Mock(return_value=watermark_store))
    monkeypatch.setattr(lane1, "UnityCatalogUploadAuditStore", Mock(return_value=audit_store))
    monkeypatch.setattr(lane1.IncrementalExtractor, "extract", Mock(side_effect=original))

    spark = cast("SparkSession", SparkStub())
    with pytest.raises(RuntimeError) as raised:
        lane1.run_lane1(spark, settings())

    assert raised.value is original
    audit_store.record.assert_called_once()
