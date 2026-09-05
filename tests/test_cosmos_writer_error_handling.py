import asyncio

import pytest

from insurance_etl.cosmos.writer import _decode_documents, _upsert_document


class ContainerStub:
    def __init__(self, failures=None):
        self.failures = list(failures or [])

    async def upsert_item(self, document, response_hook):
        response_hook({"x-ms-request-charge": "3.5"}, None)
        if self.failures:
            failure = self.failures.pop(0)
            raise failure


def test_http_failure_is_returned_as_document_failure():
    result = asyncio.run(
        _upsert_document(
            ContainerStub([RuntimeError("HTTP 429: throttled")]),
            asyncio.Semaphore(1),
            {"id": "1"},
        )
    )

    assert result[0] is False
    assert result[1] == 3.5
    error_message = result[2]
    assert error_message is not None
    assert "HTTP 429: throttled" in error_message


def test_unexpected_exception_is_returned_as_document_failure():
    result = asyncio.run(
        _upsert_document(
            ContainerStub([ConnectionError("network unavailable")]),
            asyncio.Semaphore(1),
            {"id": "1"},
        )
    )

    assert result == (False, 3.5, "ConnectionError: network unavailable")


def test_successful_upsert_returns_success_and_charge():
    result = asyncio.run(
        _upsert_document(ContainerStub(), asyncio.Semaphore(1), {"id": "1"})
    )

    assert result == (True, 3.5, None)


def test_malformed_json_raises_contextual_error():
    with pytest.raises(ValueError, match="Unable to decode Cosmos document JSON"):
        _decode_documents(["not-json"])


def test_valid_json_documents_are_decoded():
    assert _decode_documents(['{"id": "1"}']) == [{"id": "1"}]
