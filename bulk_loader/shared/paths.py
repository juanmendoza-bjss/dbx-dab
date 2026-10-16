"""Blob URI, blob path, and UTC helpers."""

from pathlib import PurePosixPath
from .config import LANDING_DIRECTORY


def relative_blob_name(blob_name: str) -> str:
    return blob_name.split("/", 1)[1] if "/" in blob_name else blob_name

def get_blob_details_from_uri(blob_uri: str) -> dict[str, str]:
    """Extract the account, client container, blob, and filename from a URI.

    The supported layout is:
    https://<account>.blob.core.windows.net/<client>/<inbound>/<filename>
    """
    prefix = "https://"
    suffix = ".blob.core.windows.net/"
    if not blob_uri.startswith(prefix):
        raise ValueError("Blob URI must use HTTPS")

    account_and_path = blob_uri[len(prefix):]
    account, separator, path = account_and_path.partition(suffix)
    if not separator or not account or not path:
        raise ValueError("Invalid Azure Blob URI")

    parts = PurePosixPath(path).parts
    if len(parts) != 3:
        raise ValueError(
            "Expected URI format "
            "https://<account>.blob.core.windows.net/<client>/"
            f"{LANDING_DIRECTORY}/<filename>"
        )

    client, directory, filename = parts
    if directory != LANDING_DIRECTORY:
        raise ValueError(
            f"Expected blob to be inside the '{LANDING_DIRECTORY}' directory"
        )
    if not filename:
        raise ValueError("Filename is required")

    return {
        "storage_account": account,
        "container": client,
        "blob_name": f"{directory}/{filename}",
        "client": client,
        "filename": filename,
    }
