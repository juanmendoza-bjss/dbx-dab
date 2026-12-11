"""Tests for the shared passwordless Azure credential."""

from unittest.mock import patch

from shared import credentials


def test_create_storage_credential_uses_one_default_credential_instance(
    monkeypatch,
):
    monkeypatch.delenv("BULK_USE_AZURE_CLI_CREDENTIAL", raising=False)
    credentials.create_storage_credential.cache_clear()

    with patch("shared.credentials.DefaultAzureCredential") as credential_type:
        first = credentials.create_storage_credential()
        second = credentials.create_storage_credential()

    assert first is second
    credential_type.assert_called_once_with()

    credentials.create_storage_credential.cache_clear()
