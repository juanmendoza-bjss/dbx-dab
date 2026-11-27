from __future__ import annotations

from typing import TYPE_CHECKING

from insurance_etl.audit.failure_store import UnityCatalogUploadFailureStore
from insurance_etl.audit.sanitization import UnityCatalogSanitizationStore
from insurance_etl.audit.store import UnityCatalogUploadAuditStore
from insurance_etl.config.settings import ControlTables
from insurance_etl.watermark.store import UnityCatalogWatermarkStore

if TYPE_CHECKING:
    from pyspark.sql import SparkSession


def ensure_control_tables(
    spark: SparkSession,
    control: ControlTables,
    *,
    pipeline_name: str,
) -> None:
    """Create the external UC operational tables if they do not already exist."""
    UnityCatalogWatermarkStore(
        spark,
        control.watermark_fqn,
        pipeline_name,
        # control.watermark_location,
    ).ensure_table()
    UnityCatalogUploadAuditStore(
        spark,
        control.upload_audit_fqn,
        # control.upload_audit_location,
    ).ensure_table()
    UnityCatalogUploadFailureStore(
        spark,
        control.upload_failure_fqn,
    ).ensure_table()
    UnityCatalogSanitizationStore(
        spark,
        control.sanitization_fqn,
    ).ensure_table()
