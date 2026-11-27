from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession


class UnityCatalogSanitizationStore:
    """Persist document-level VRM and policy-number sanitization events."""

    def __init__(
        self,
        spark: SparkSession,
        table_name: str,
    ) -> None:
        self._spark = spark
        self._table_name = table_name

    def ensure_table(self) -> None:
        self._spark.sql(
            """
            CREATE TABLE IF NOT EXISTS IDENTIFIER(:table_name) (
                run_id STRING NOT NULL,
                document_id STRING NOT NULL,
                original_vrm STRING,
                sanitized_vrm STRING,
                original_policy_nbr STRING,
                sanitized_policy_nbr STRING,
                created_on TIMESTAMP NOT NULL
            ) USING DELTA
            COMMENT 'Document-level sanitization events for the insurance publisher'
            """,
            args={
                "table_name": self._table_name,
            },
        )

    def record_documents(
        self,
        documents: DataFrame,
        *,
        run_id: str,
    ) -> dict[str, int]:
        """Append documents whose VRM or policy number was sanitized."""
        from pyspark.sql import functions as F

        sanitization_records = (
            documents
            .filter(F.col("sanitization_required"))
            .select(
                F.lit(run_id).alias("run_id"),
                "document_id",
                "original_vrm",
                "sanitized_vrm",
                "original_policy_nbr",
                "sanitized_policy_nbr",
                F.current_timestamp().alias("created_on"),
            )
        )

        sanitization_records.write.mode("append").saveAsTable(
            self._table_name
        )

        summary_row = (
            self._spark.table(self._table_name)
            .filter(F.col("run_id") == F.lit(run_id))
            .agg(
                F.count(F.lit(1)).alias("records"),
                F.coalesce(
                    F.sum(
                        F.when(
                            F.col("original_vrm")
                            != F.col("sanitized_vrm"),
                            F.lit(1),
                        ).otherwise(F.lit(0))
                    ),
                    F.lit(0),
                ).alias("vrm_sanitized_count"),
                F.coalesce(
                    F.sum(
                        F.when(
                            F.col("original_policy_nbr")
                            != F.col("sanitized_policy_nbr"),
                            F.lit(1),
                        ).otherwise(F.lit(0))
                    ),
                    F.lit(0),
                ).alias("policy_nbr_sanitized_count"),
            )
            .first()
        )

        if summary_row is None:
            raise RuntimeError(
                "Unable to calculate sanitization summary "
                f"for run_id={run_id}"
            )

        return {
            "records": int(summary_row["records"]),
            "vrm_sanitized_count": int(
                summary_row["vrm_sanitized_count"]
            ),
            "policy_nbr_sanitized_count": int(
                summary_row["policy_nbr_sanitized_count"]
            ),
        }
