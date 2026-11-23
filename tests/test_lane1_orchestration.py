from datetime import datetime, timezone
from typing import TYPE_CHECKING, cast
from unittest.mock import Mock

import pytest

from insurance_etl.config.settings import RuntimeSettings
from insurance_etl.orchestration import lane1
from insurance_etl.shared.models import CosmosUploadFailure, CosmosWriteError, UploadMetrics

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
        "publisher",
        Mock(),
        Mock(
            watermark_fqn="wm",
            upload_audit_fqn="audit",
            upload_failure_fqn="failures",
        ),
        Mock(),
    )


def install_pipeline_mocks(monkeypatch, metrics, watermark=None):
    wm = Mock()
    wm.read.return_value = watermark
    audit = Mock()
    failure_store = Mock()
    extractor = Mock()
    extractor.extract.return_value = Mock(name="candidates")
    mapper = Mock(name="documents")
    writer = Mock()
    writer.write.return_value = metrics
    monkeypatch.setattr(lane1, "UnityCatalogWatermarkStore", Mock(return_value=wm))
    monkeypatch.setattr(lane1, "UnityCatalogUploadAuditStore", Mock(return_value=audit))
    monkeypatch.setattr(
        lane1,
        "UnityCatalogUploadFailureStore",
        Mock(return_value=failure_store),
    )
    monkeypatch.setattr(lane1, "IncrementalExtractor", Mock(return_value=extractor))
    monkeypatch.setattr(lane1, "build_cosmos_documents", mapper)
    monkeypatch.setattr(lane1, "CosmosWriter", Mock(return_value=writer))
    return wm, audit, extractor, mapper, writer, failure_store


def make_failure(number: int) -> CosmosUploadFailure:
    return CosmosUploadFailure(
        run_id="run-123",
        document_id=f"DOC-{number}",
        vrm=f"VRM{number}",
        document_json=f'{{"id":"DOC-{number}","vrm":"VRM{number}"}}',
        error_message="transient failure",
        status="PENDING",
        created_on=datetime(2026, 1, 1, tzinfo=timezone.utc),
    )


def test_success_commits_before_success_audit(monkeypatch):
    previous = datetime(2026, 1, 1, tzinfo=timezone.utc)
    new = datetime(2026, 1, 2, tzinfo=timezone.utc)
    metrics = UploadMetrics(
        attempted=2,
        succeeded=2,
        max_source_watermark=new,
    )

    wm, audit, extractor, mapper, writer, _failure_store = install_pipeline_mocks(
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
    wm, audit, extractor, mapper, _writer, _failure_store = install_pipeline_mocks(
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


def test_two_percent_failures_commit_watermark_and_record_partial_success(monkeypatch):
    new_watermark = datetime(2026, 1, 2, tzinfo=timezone.utc)
    metrics = UploadMetrics(
        attempted=100,
        succeeded=98,
        failed=2,
        max_source_watermark=new_watermark,
        failures=(make_failure(1), make_failure(2)),
        error_message="representative failure",
    )
    wm, audit, _extractor, _mapper, writer, failure_store = install_pipeline_mocks(
        monkeypatch,
        UploadMetrics(),
    )
    writer.write.side_effect = CosmosWriteError("aggregate failure", metrics)
    spark = SparkStub()

    result = lane1.run_lane1(cast("SparkSession", spark), make_settings())

    assert result == metrics
    wm.commit.assert_called_once()
    failure_store.record_many.assert_called_once_with(failures=metrics.failures)
    assert audit.record.call_args.kwargs["status"] == "SUCCEEDED_WITH_FAILURES"
    assert "failures" in audit.record.call_args.kwargs["metrics"].error_message
    assert "representative failure" not in audit.record.call_args.kwargs["metrics"].error_message


def test_more_than_two_percent_failures_do_not_commit_watermark(monkeypatch):
    metrics = UploadMetrics(
        attempted=100,
        succeeded=97,
        failed=3,
        max_source_watermark=datetime(2026, 1, 2, tzinfo=timezone.utc),
        failures=(make_failure(1), make_failure(2), make_failure(3)),
        error_message="representative failure",
    )
    wm, audit, _extractor, _mapper, writer, failure_store = install_pipeline_mocks(
        monkeypatch,
        UploadMetrics(),
    )
    writer.write.side_effect = CosmosWriteError("aggregate failure", metrics)
    spark = SparkStub()

    with pytest.raises(CosmosWriteError):
        lane1.run_lane1(cast("SparkSession", spark), make_settings())

    wm.commit.assert_not_called()
    failure_store.record_many.assert_called_once_with(failures=metrics.failures)
    assert audit.record.call_args.kwargs["status"] == "FAILED_PENDING_RECOVERY"
