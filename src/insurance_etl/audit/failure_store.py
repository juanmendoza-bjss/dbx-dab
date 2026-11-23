from __future__ import annotations

from collections.abc import Iterable
from typing import TYPE_CHECKING

from insurance_etl.shared.models import CosmosUploadFailure

if TYPE_CHECKING:
    from pyspark.sql import SparkSession


class UnityCatalogUploadFailureStore:
    """Document-level Cosmos failures stored in a Unity Catalog Delta table."""

    def __init__(self, spark: SparkSession, table_name: str) -> None:
        self._spark = spark
        self._table_name = table_name

    def ensure_table(self) -> None:
        self._spark.sql(
            """
            CREATE TABLE IF NOT EXISTS IDENTIFIER(:table_name) (
                run_id STRING NOT NULL,
                document_id STRING NOT NULL,
                vrm STRING,
                document_json STRING NOT NULL,
                error_message STRING NOT NULL,
                status STRING NOT NULL,
                created_on TIMESTAMP NOT NULL
            ) USING DELTA
            COMMENT 'Document-level Cosmos upload failures for the insurance publisher'
            """,
            args={"table_name": self._table_name},
        )

    def record(self, *, failure: CosmosUploadFailure) -> None:
        """Persist one failure using the same batched implementation."""
        self.record_many(failures=(failure,))

    def record_many(self, *, failures: Iterable[CosmosUploadFailure]) -> None:
        """Append all supplied failures with one Spark/Delta write."""
        failure_list = list(failures)
        if not failure_list:
            return

        from pyspark.sql.types import StringType, StructField, StructType, TimestampType

        rows = [
            (
                failure.run_id,
                failure.document_id,
                failure.vrm,
                failure.document_json,
                failure.error_message,
                failure.status,
                failure.created_on,
            )
            for failure in failure_list
        ]
        schema = StructType(
            [
                StructField("run_id", StringType(), nullable=False),
                StructField("document_id", StringType(), nullable=False),
                StructField("vrm", StringType(), nullable=True),
                StructField("document_json", StringType(), nullable=False),
                StructField("error_message", StringType(), nullable=False),
                StructField("status", StringType(), nullable=False),
                StructField("created_on", TimestampType(), nullable=False),
            ]
        )
        dataframe = self._spark.createDataFrame(rows, schema=schema)
        dataframe.write.mode("append").saveAsTable(self._table_name)
