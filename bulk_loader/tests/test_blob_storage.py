"""Tests for shared Blob Storage movement helpers."""

from unittest.mock import Mock

import pytest
from azure.core.exceptions import AzureError

from shared.blob_storage import blob_exists, copy_blob


def test_copy_blob_starts_copy_using_source_blob_url():
    source_container = Mock()
    destination_container = Mock()
    source_blob = source_container.get_blob_client.return_value
    destination_blob = destination_container.get_blob_client.return_value
    source_blob.url = (
        "https://tpidevsa.blob.core.windows.net/"
        "client1/inbound/file.csv"
    )

    copy_blob(
        source_container,
        "inbound/file.csv",
        destination_container,
        "client1/file.csv",
    )

    source_container.get_blob_client.assert_called_once_with(
        "inbound/file.csv"
    )
    destination_container.get_blob_client.assert_called_once_with(
        "client1/file.csv"
    )
    destination_blob.start_copy_from_url.assert_called_once_with(
        source_blob.url
    )


def test_blob_exists_returns_true_when_destination_exists():
    container = Mock()
    container.get_blob_client.return_value.exists.return_value = True

    assert blob_exists(container, "client1/file.csv") is True

    container.get_blob_client.assert_called_once_with("client1/file.csv")
    container.get_blob_client.return_value.exists.assert_called_once_with()


def test_blob_exists_returns_false_when_destination_is_missing():
    container = Mock()
    container.get_blob_client.return_value.exists.return_value = False

    assert blob_exists(container, "client1/file.csv") is False


def test_copy_blob_propagates_copy_failure():
    source_container = Mock()
    destination_container = Mock()
    source_blob = source_container.get_blob_client.return_value
    destination_blob = destination_container.get_blob_client.return_value
    source_blob.url = (
        "https://tpidevsa.blob.core.windows.net/"
        "client1/inbound/file.csv"
    )
    destination_blob.start_copy_from_url.side_effect = AzureError(
        "copy failed"
    )

    with pytest.raises(AzureError, match="copy failed"):
        copy_blob(
            source_container,
            "inbound/file.csv",
            destination_container,
            "client1/file.csv",
        )


def test_missing_destination_prevents_successful_move():
    destination_container = Mock()
    destination_container.get_blob_client.return_value.exists.return_value = False

    assert blob_exists(destination_container, "client1/file.csv") is False
