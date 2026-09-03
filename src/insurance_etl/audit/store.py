from __future__ import annotations

from datetime import datetime
from typing import TYPE_CHECKING

from insurance_etl.shared.models import UploadMetrics

if TYPE_CHECKING:
    from pyspark.sql import SparkSession


class UnityCatalogUploadAuditStore:
    """Append-only operational events for Cosmos publish runs."""

    def __init__(
        self,
        spark: SparkSession,
        table_name: str,
        # table_location: str | None = None,
    ) -> None:
        self._spark = spark
        self._table_name = table_name
        # self._table_location = table_location

    def ensure_table(self) -> None:
        # if not self._table_location:
        #     raise ValueError("upload audit table location is required for external table creation")
        self._spark.sql(
            """
            CREATE TABLE IF NOT EXISTS IDENTIFIER(:table_name) (
                run_id STRING NOT NULL,
                pipeline_name STRING NOT NULL,
                lane STRING NOT NULL,
                status STRING NOT NULL,
                source_watermark TIMESTAMP,
                target_watermark TIMESTAMP,
                attempted_rows BIGINT NOT NULL,
                succeeded_rows BIGINT NOT NULL,
                failed_rows BIGINT NOT NULL,
                request_charge DOUBLE NOT NULL,
                upload_duration_ms BIGINT NOT NULL,
                error_message STRING,
                created_on TIMESTAMP NOT NULL
            ) USING DELTA
            -- LOCATION :table_location
            COMMENT 'Cosmos upload metrics for the insurance publisher'
            """,
            args={
                "table_name": self._table_name,
                # "table_location": self._table_location,
            },
        )

    def record(
        self,
        *,
        run_id: str,
        pipeline_name: str,
        lane: str,
        status: str,
        source_watermark: datetime | None,
        metrics: UploadMetrics,
    ) -> None:
        self._spark.sql(
            """
            INSERT INTO IDENTIFIER(:table_name) (
                run_id, pipeline_name, lane, status, source_watermark, target_watermark,
                attempted_rows, succeeded_rows, failed_rows, request_charge,
                upload_duration_ms, error_message, created_on
            ) VALUES (
                :run_id, :pipeline_name, :lane, :status, :source_watermark, :target_watermark,
                :attempted_rows, :succeeded_rows, :failed_rows, :request_charge,
                :upload_duration_ms, :error_message, current_timestamp()
            )
            """,
            args={
                "table_name": self._table_name,
                "run_id": run_id,
                "pipeline_name": pipeline_name,
                "lane": lane,
                "status": status,
                "source_watermark": source_watermark,
                "target_watermark": metrics.max_source_watermark,
                "attempted_rows": metrics.attempted,
                "succeeded_rows": metrics.succeeded,
                "failed_rows": metrics.failed,
                "request_charge": metrics.request_charge,
                "upload_duration_ms": metrics.duration_ms,
                "error_message": metrics.error_message,
            },
        )
