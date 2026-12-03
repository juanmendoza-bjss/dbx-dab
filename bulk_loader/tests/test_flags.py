"""Tests for outbound flag-file creation."""

from datetime import datetime, timezone
from unittest.mock import ANY, Mock, patch

from shared.config import OUTBOUND_BLOB_TAGS
from shared.flags import write_flag


def test_write_flag_applies_outbound_retention_tags():
    container = Mock()
    completed_at = datetime(2026, 11, 27, 12, 0, 0, tzinfo=timezone.utc)
    flag_metrics = {
        "status": "SUCCESS",
        "reason": "None",
    }

    with patch("shared.flags.READ_DIRECTORY", "outbound"):
        write_flag(
            container,
            "client1",
            "client1_upload.csv",
            "SUCCESS",
            flag_metrics,
            completed_at,
        )

    container.upload_blob.assert_called_once_with(
        name="outbound/client1_upload_success_20261127120000.flg",
        data=ANY,
        overwrite=True,
        tags=OUTBOUND_BLOB_TAGS,
    )
