"""Shared Azure credential configuration."""

from functools import lru_cache

from azure.core.credentials import TokenCredential
from azure.identity import DefaultAzureCredential


@lru_cache(maxsize=1)
def create_storage_credential() -> TokenCredential:
    """Return the shared credential for local and Azure execution."""
    return DefaultAzureCredential()
