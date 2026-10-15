"""Shared Azure credential configuration."""

import os

from azure.identity import DefaultAzureCredential


def create_storage_credential() -> DefaultAzureCredential:
    """Create the storage credential for local or Azure execution."""
    use_cli_credential = os.getenv(
        "BULK_USE_AZURE_CLI_CREDENTIAL",
        "false",
    ).lower() in {"1", "true", "yes"}

    return DefaultAzureCredential(
        exclude_managed_identity_credential=use_cli_credential
    )
