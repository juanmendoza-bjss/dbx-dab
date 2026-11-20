from __future__ import annotations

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
        self._spark.sql(
            """
            INSERT INTO IDENTIFIER(:table_name) (
                run_id, document_id, vrm, document_json, error_message, status, created_on
            ) VALUES (
                :run_id, :document_id, :vrm, :document_json, :error_message, :status, :created_on
            )
            """,
            args={
                "table_name": self._table_name,
                "run_id": failure.run_id,
                "document_id": failure.document_id,
                "vrm": failure.vrm,
                "document_json": failure.document_json,
                "error_message": failure.error_message,
                "status": failure.status,
                "created_on": failure.created_on,
            },
        )
