import asyncio
from unittest.mock import Mock

import pandas as pd
import pytest

from insurance_etl.config.settings import CosmosSettings
from insurance_etl.cosmos import writer
from insurance_etl.shared.models import CosmosWriteError


class ContainerStub:
    def __init__(self, failures=None, charge="3.5"):
        self.failures = list(failures or [])
        self.charge = charge
        self.documents = []

    async def upsert_item(self, document, response_hook):
        self.documents.append(document)
        response_hook({"x-ms-request-charge": self.charge}, None)
        if self.failures:
            raise self.failures.pop(0)


class ClientStub:
    def __init__(self, container):
        self.container = container
        self.database = None
        self.container_name = None
        self.closed = False

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_args):
        self.closed = True
        return False

    def get_database_client(self, database):
        self.database = database
        return self

    def get_container_client(self, container):
        self.container_name = container
        return self.container


@pytest.fixture
def cosmos_settings():
    return CosmosSettings(
        endpoint="https://example",
        credential="secret",
        database="db",
        container="container",
        write_partitions=1,
        max_concurrency=2,
        operation_buffer=2,
        retry_total=7,
    )


def make_batch(*document_ids, watermark="2026-01-01"):
    return pd.DataFrame(
        {
            "document_json": [f'{{"id":"{document_id}"}}' for document_id in document_ids],
            "source_watermark": pd.to_datetime([watermark] * len(document_ids)),
        }
    )


def test_decode_documents_returns_objects():
    assert writer._decode_documents(['{"id": "1"}', '{"id": "2"}']) == [
        {"id": "1"},
        {"id": "2"},
    ]


def test_decode_documents_rejects_malformed_json():
    with pytest.raises(ValueError, match="Unable to decode Cosmos document JSON"):
        writer._decode_documents(["not-json"])


@pytest.mark.parametrize(
    ("failure", "expected_message"),
    [
        (RuntimeError("HTTP 429: throttled"), "RuntimeError: HTTP 429: throttled"),
        (ConnectionError("network unavailable"), "ConnectionError: network unavailable"),
    ],
)
def test_upsert_document_converts_exception_to_failure_metric(failure, expected_message):
    result = asyncio.run(
        writer._upsert_document(ContainerStub([failure]), asyncio.Semaphore(1), {"id": "1"})
    )

    assert result == (False, 3.5, expected_message)


def test_upsert_document_returns_success_and_request_charge():
    result = asyncio.run(
        writer._upsert_document(ContainerStub(), asyncio.Semaphore(1), {"id": "1"})
    )

    assert result == (True, 3.5, None)


def test_chunks_preserve_documents_and_final_partial_chunk():
    documents = [{"id": str(value)} for value in range(5)]

    assert list(writer._chunks(documents, 2)) == [
        documents[0:2],
        documents[2:4],
        documents[4:5],
    ]


def test_upload_partition_aggregates_success_and_uses_configuration(
    monkeypatch,
    cosmos_settings,
):
    container = ContainerStub()
    client = ClientStub(container)
    factory = Mock(return_value=client)
    monkeypatch.setattr(writer, "_create_cosmos_client", factory)

    metrics = asyncio.run(
        writer._upload_partition(
            iter([make_batch("1", "2", watermark="2026-01-02")]),
            cosmos_settings,
        )
    )[0]

    assert metrics["attempted"] == 2
    assert metrics["succeeded"] == 2
    assert metrics["failed"] == 0
    assert metrics["request_charge"] == 7.0
    assert metrics["max_source_watermark"].date().isoformat() == "2026-01-02"
    assert factory.call_args.args == (cosmos_settings,)
    assert client.database == "db"
    assert client.container_name == "container"
    assert client.closed is True


def test_upload_partition_aggregates_mixed_results_and_limits_errors(
    monkeypatch,
    cosmos_settings,
):
    failures = [RuntimeError(f"failure-{number}") for number in range(6)]
    container = ContainerStub(failures, charge="1")
    monkeypatch.setattr(
        writer,
        "_create_cosmos_client",
        Mock(return_value=ClientStub(container)),
    )

    metrics = asyncio.run(
        writer._upload_partition(iter([make_batch(*map(str, range(6)))]), cosmos_settings)
    )[0]

    assert metrics["attempted"] == 6
    assert metrics["succeeded"] == 0
    assert metrics["failed"] == 6
    assert metrics["request_charge"] == 6.0
    assert metrics["error_message"].count("failure-") == 5


def test_upload_partition_rejects_bad_json_before_upload(monkeypatch, cosmos_settings):
    container = ContainerStub()
    monkeypatch.setattr(
        writer,
        "_create_cosmos_client",
        Mock(return_value=ClientStub(container)),
    )
    invalid_batch = pd.DataFrame(
        {
            "document_json": ["not-json"],
            "source_watermark": pd.to_datetime(["2026-01-01"]),
        }
    )

    with pytest.raises(ValueError, match="Unable to decode Cosmos document JSON"):
        asyncio.run(writer._upload_partition(iter([invalid_batch]), cosmos_settings))

    assert container.documents == []


def test_upload_partition_handles_empty_batch(monkeypatch, cosmos_settings):
    container = ContainerStub()
    monkeypatch.setattr(
        writer,
        "_create_cosmos_client",
        Mock(return_value=ClientStub(container)),
    )
    empty_batch = pd.DataFrame(
        {
            "document_json": pd.Series(dtype=str),
            "source_watermark": pd.Series(dtype="datetime64[ns]"),
        }
    )

    metrics = asyncio.run(writer._upload_partition(iter([empty_batch]), cosmos_settings))[0]

    assert metrics["attempted"] == 0
    assert metrics["succeeded"] == 0
    assert metrics["failed"] == 0
    assert metrics["max_source_watermark"] is None


def test_write_raises_cosmos_write_error_for_aggregate_failure(
    monkeypatch,
    cosmos_settings,
):
    pytest.importorskip("pyspark")
    aggregate = Mock()
    aggregate.repartition.return_value = aggregate
    aggregate.mapInPandas.return_value = aggregate
    aggregate.agg.return_value = aggregate
    aggregate.collect.return_value = [
        {
            "attempted": 2,
            "succeeded": 1,
            "failed": 1,
            "request_charge": 3.5,
            "max_source_watermark": None,
            "error_message": "throttled",
        }
    ]

    with pytest.raises(CosmosWriteError) as raised:
        writer.CosmosWriter(cosmos_settings).write(aggregate)

    assert raised.value.metrics.attempted == 2
    assert raised.value.metrics.failed == 1


def test_write_returns_aggregate_metrics_when_all_documents_succeed(
    cosmos_settings,
):
    pytest.importorskip("pyspark")
    aggregate = Mock()
    aggregate.repartition.return_value = aggregate
    aggregate.mapInPandas.return_value = aggregate
    aggregate.agg.return_value = aggregate
    aggregate.collect.return_value = [
        {
            "attempted": 2,
            "succeeded": 2,
            "failed": 0,
            "request_charge": 7.0,
            "max_source_watermark": None,
            "error_message": "",
        }
    ]

    metrics = writer.CosmosWriter(cosmos_settings).write(aggregate)

    assert metrics.attempted == 2
    assert metrics.succeeded == 2
    assert metrics.failed == 0
    assert metrics.request_charge == 7.0
    assert metrics.error_message is None
    assert metrics.duration_ms >= 0
