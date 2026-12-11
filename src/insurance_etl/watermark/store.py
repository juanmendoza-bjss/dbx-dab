from __future__ import annotations

from datetime import datetime, timedelta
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

    def read_latest(self) -> datetime | None:
        """Return the most recently committed watermark."""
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

    def read_ingestion_start(self) -> datetime | None:
        """Return the watermark used to start the next ingestion window.

        Once the table has at least two records, the second most recent record
        is returned intentionally. This creates an overlap with the previous
        window so that records arriving late in the deep clone can still be
        published. With exactly one record, the latest value is moved back by
        one hour to bootstrap the overlap; with no records, ``None`` is
        returned and the existing initial-load behavior applies.
        """
        rows = self._spark.sql(
            """
            SELECT watermark_value
            FROM IDENTIFIER(:table_name)
            WHERE pipeline_name = :pipeline_name
            ORDER BY created_on DESC
            LIMIT 2
            """,
            args={
                "table_name": self._table_name,
                "pipeline_name": self._pipeline_name,
            },
        ).collect()
        if len(rows) >= 2:
            return rows[1]["watermark_value"]
        if not rows or rows[0]["watermark_value"] is None:
            return None
        return rows[0]["watermark_value"] - timedelta(hours=1)

    def read(self) -> datetime | None:
        """Backward-compatible alias for the latest committed watermark."""
        return self.read_latest()

    def commit(
        self,
        *,
        previous_value: datetime | None,
        new_value: datetime,
        run_id: str,
        expected_latest_value: datetime | None = None,
    ) -> None:
        if previous_value is not None and new_value < previous_value:
            raise ValueError("A watermark cannot move backwards")

        latest = self.read_latest()
        expected_latest = (
            previous_value
            if expected_latest_value is None
            else expected_latest_value
        )
        if latest != expected_latest:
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
