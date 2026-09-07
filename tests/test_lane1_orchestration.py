from datetime import datetime, timezone
from typing import TYPE_CHECKING, cast
from unittest.mock import Mock

import pytest

from insurance_etl.config.settings import RuntimeSettings
from insurance_etl.orchestration import lane1
from insurance_etl.shared.models import UploadMetrics

if TYPE_CHECKING:
    from pyspark.sql import SparkSession


class SparkStub:
    class Conf:
        def __init__(self):
            self.calls = []

        def set(self, *args):
            self.calls.append(args)

    def __init__(self):
        self.conf = self.Conf()


def make_settings():
    return RuntimeSettings(
        "publisher", Mock(), Mock(watermark_fqn="wm", upload_audit_fqn="audit"), Mock()
    )


def install_pipeline_mocks(monkeypatch, metrics, watermark=None):
    wm = Mock()
    wm.read.return_value = watermark
    audit = Mock()
    extractor = Mock()
    extractor.extract.return_value = Mock(name="candidates")
    mapper = Mock(name="documents")
    writer = Mock()
    writer.write.return_value = metrics
    monkeypatch.setattr(lane1, "UnityCatalogWatermarkStore", Mock(return_value=wm))
    monkeypatch.setattr(lane1, "UnityCatalogUploadAuditStore", Mock(return_value=audit))
    monkeypatch.setattr(lane1, "IncrementalExtractor", Mock(return_value=extractor))
    monkeypatch.setattr(lane1, "build_cosmos_documents", mapper)
    monkeypatch.setattr(lane1, "CosmosWriter", Mock(return_value=writer))
    return wm, audit, extractor, mapper, writer


def test_success_commits_before_success_audit(monkeypatch):
    previous = datetime(2026, 1, 1, tzinfo=timezone.utc)
    new = datetime(2026, 1, 2, tzinfo=timezone.utc)
    metrics = UploadMetrics(
        attempted=2,
        succeeded=2,
        max_source_watermark=new,
    )

    wm, audit, extractor, mapper, writer = install_pipeline_mocks(
        monkeypatch,
        metrics,
        previous,
    )

    events = []

    def record_commit(**kwargs):
        events.append("commit")

    def record_audit(**kwargs):
        events.append("audit")

    wm.commit.side_effect = record_commit
    audit.record.side_effect = record_audit

    spark = SparkStub()
    result = lane1.run_lane1(
        cast("SparkSession", spark),
        make_settings(),
    )

    assert result == metrics
    assert events == ["commit", "audit"]
    extractor.extract.assert_called_once_with(previous)
    mapper.assert_called_once()
    writer.write.assert_called_once()
    assert audit.record.call_args.kwargs["status"] == "SUCCEEDED"
    assert spark.conf.calls == [
        ("spark.sql.session.timeZone", "UTC"),
    ]


def test_no_data_does_not_commit_watermark(monkeypatch):
    wm, audit, *_ = install_pipeline_mocks(monkeypatch, UploadMetrics(), None)
    spark = SparkStub()

    lane1.run_lane1(cast("SparkSession", spark), make_settings())

    wm.commit.assert_not_called()
    assert audit.record.call_args.kwargs["status"] == "NO_DATA"


@pytest.mark.parametrize("failure_stage", ["read", "extract", "map", "commit"])
def test_pipeline_failures_are_audited_and_reraised(monkeypatch, failure_stage):
    wm, audit, extractor, mapper, _writer = install_pipeline_mocks(
        monkeypatch, UploadMetrics(attempted=1, max_source_watermark=datetime.now(timezone.utc))
    )
    error = RuntimeError(failure_stage)
    if failure_stage == "read":
        wm.read.side_effect = error
    elif failure_stage == "extract":
        extractor.extract.side_effect = error
    elif failure_stage == "map":
        mapper.side_effect = error
    else:
        wm.commit.side_effect = error

    with pytest.raises(RuntimeError) as raised:
        spark = SparkStub()
        lane1.run_lane1(cast("SparkSession", spark), make_settings())

    assert raised.value is error
    assert audit.record.call_args.kwargs["status"] == "FAILED"
