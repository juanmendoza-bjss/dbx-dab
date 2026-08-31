from __future__ import annotations

from datetime import datetime
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.sql import SparkSession


class UnityCatalogWatermarkStore:
    """Append-only watermark history stored in a Unity Catalog Delta table."""

    def __init__(
        self,
        spark: SparkSession,
        table_name: str,
        pipeline_name: str,
        # table_location: str | None = None,
    ) -> None:
        self._spark = spark
        self._table_name = table_name
        self._pipeline_name = pipeline_name
        # self._table_location = table_location

    def ensure_table(self) -> None:
        # if not self._table_location:
        #     raise ValueError("watermark table location is required for external table creation")
        self._spark.sql(
            """
            CREATE TABLE IF NOT EXISTS IDENTIFIER(:table_name) (
                pipeline_name STRING NOT NULL,
                watermark_value TIMESTAMP,
                created_on TIMESTAMP NOT NULL,
                run_id STRING NOT NULL,
                previous_watermark_value TIMESTAMP
            ) USING DELTA
            -- LOCATION :table_location
            COMMENT 'Successful source watermarks for the insurance publisher'
            """,
            args={
                "table_name": self._table_name,
                # "table_location": self._table_location,
            },
        )

    def read(self) -> datetime | None:
        rows = self._spark.sql(
            """
            SELECT watermark_value
            FROM IDENTIFIER(:table_name)
            WHERE pipeline_name = :pipeline_name
            ORDER BY created_on DESC
            LIMIT 1
            """,
            args={
                "table_name": self._table_name,
                "pipeline_name": self._pipeline_name,
            },
        ).collect()
        return rows[0]["watermark_value"] if rows else None

    def commit(
        self,
        *,
        previous_value: datetime | None,
        new_value: datetime,
        run_id: str,
    ) -> None:
        if previous_value is not None and new_value < previous_value:
            raise ValueError("A watermark cannot move backwards")

        latest = self.read()
        if latest != previous_value:
            raise RuntimeError(
                "Watermark changed during the run. Refusing to overwrite a newer checkpoint."
            )

        self._spark.sql(
            """
            INSERT INTO IDENTIFIER(:table_name)
            (pipeline_name, watermark_value, created_on, run_id, previous_watermark_value)
            VALUES (:pipeline_name, :watermark_value, current_timestamp(), :run_id, :previous_value)
            """,
            args={
                "table_name": self._table_name,
                "pipeline_name": self._pipeline_name,
                "watermark_value": new_value,
                "run_id": run_id,
                "previous_value": previous_value,
            },
        )
