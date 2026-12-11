"""Tests for the Function binding configuration contract."""

from shared.config import QUEUE_CONNECTION_PREFIX


def test_queue_trigger_uses_the_platform_defined_connection_prefix():
    assert QUEUE_CONNECTION_PREFIX == "BULK_QUEUE"
