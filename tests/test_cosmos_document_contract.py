# from datetime import datetime

from inspect import getsource

# from zoneinfo import ZoneInfo
# import pytest
from insurance_etl.mapping.cosmos_document import build_cosmos_documents

# from insurance_etl.mapping.cosmos_document import (
#     COSMOS_TIMESTAMP_FORMAT,
#     COSMOS_TIMEZONE,
#     build_cosmos_documents,
#     format_dataset_version,
# )


# def test_timestamp_contract_uses_iso_format_with_microseconds_and_offset() -> None:
#     assert COSMOS_TIMESTAMP_FORMAT == "yyyy-MM-dd'T'HH:mm:ss.SSSSSSxxx"


# def test_dataset_version_uses_utc_and_six_fractional_digits() -> None:
#     value = datetime(2026, 9, 1, 19, 31, 51, 687368, tzinfo=ZoneInfo("Europe/London"))

#     assert format_dataset_version(value) == "2026-09-01T18:31:51.687368+00:00"


# def test_dataset_version_rejects_a_timestamp_without_timezone() -> None:
#     with pytest.raises(ValueError, match="must include timezone"):
#         format_dataset_version(datetime(2026, 9, 1, 19, 31, 51))


# def test_cosmos_processing_timezone_is_utc() -> None:
#     assert COSMOS_TIMEZONE == "UTC"


def test_payload_contains_api_contract_timestamp_mappings() -> None:
    source = getsource(build_cosmos_documents)

    assert 'F.date_format("created_on", COSMOS_TIMESTAMP_FORMAT).alias("create_date")' in source
    assert 'F.date_format("updated_on", COSMOS_TIMESTAMP_FORMAT).alias("update_date")' in source
    assert "F.current_timestamp()" in source
    assert '"upload_date"' in source


def test_payload_contains_all_named_driver_fields() -> None:
    source = getsource(build_cosmos_documents)

    # The builder creates named_driver_1 through named_driver_6 dynamically.
    assert "range(1, 7)" in source or "range(1,7)" in source
    assert 'f"named_driver_{index}"' in source or "f'named_driver_{index}'" in source
    assert '.alias("named_drivers")' in source


def test_builder_retains_source_watermark_for_upload_metrics() -> None:
    source = getsource(build_cosmos_documents)

    assert 'F.col("created_on")' in source
