from __future__ import annotations

from datetime import datetime
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.sql import DataFrame


COSMOS_TIMESTAMP_FORMAT = "yyyy-MM-dd'T'HH:mm:ss.SSSSSSxxx"
API_DATE_FORMAT = "yyyy-MM-dd"
SOURCE_COMPACT_DATE_FORMAT = "yyyyMMdd"
COSMOS_ID_DELIMITER = "-"
COSMOS_ILLEGAL_ID_CHARACTERS = r"[/\\?#\x00-\x1F\x7F]"


def build_cosmos_documents(
    candidate_rows: DataFrame,
    *,
    dataset_version: datetime,
) -> tuple[DataFrame, DataFrame]:
    """Build Cosmos documents and document-level sanitization records."""
    from pyspark.sql import functions as F

    # def cosmos_id_sanitation(column_name: str):
    #     """Replace characters that are illegal in a Cosmos DB item ID."""
    #     return F.regexp_replace(
    #         F.col(column_name).cast("string"),
    #         COSMOS_ILLEGAL_ID_CHARACTERS,
    #         COSMOS_ID_DELIMITER,
    #     )

    def sanitize_id_part(column_name: str):
        return F.regexp_replace(
            F.col(column_name).cast("string"),
            COSMOS_ILLEGAL_ID_CHARACTERS,
            "-",
        )

    def policyholder_dob_format(column_name: str):
        """Convert source dates stored as YYYYMMDD strings to the API date format."""
        return F.date_format(
            F.expr(f"try_to_date(CAST(`{column_name}` AS STRING), '{SOURCE_COMPACT_DATE_FORMAT}')"),
            API_DATE_FORMAT,
        )

    def _named_driver_dob_format(column_name: str):
        return F.date_format(F.col(column_name), API_DATE_FORMAT)

    def named_driver(index: int):
        return F.struct(
            F.col(f"nm_dr_{index}_name").alias("name"),
            _named_driver_dob_format(f"nm_dr_{index}_dob").alias("dob"),
            F.col(f"nm_dr_{index}_excluded").alias("excluded"),
        )

    sanitized_vrm = sanitize_id_part("vrm")
    sanitized_policy_nbr = sanitize_id_part("policy_nbr")
    cosmos_document_id = F.concat_ws(
        "-",
        sanitized_vrm,
        sanitized_policy_nbr,
    )

    vrm_was_sanitized = (
        F.col("vrm").isNotNull()
        & sanitized_vrm.isNotNull()
        & (sanitized_vrm != F.col("vrm").cast("string"))
    )
    policy_nbr_was_sanitized = (
        F.col("policy_nbr").isNotNull()
        & sanitized_policy_nbr.isNotNull()
        & (
            sanitized_policy_nbr
            != F.col("policy_nbr").cast("string")
        )
    )
    sanitization_required = (
        vrm_was_sanitized | policy_nbr_was_sanitized
    )

    document = F.struct(
        cosmos_document_id.alias("id"),
        F.col("vrm"),
        "policy_nbr",
        F.lit(dataset_version.isoformat()).alias("datasetVersion"),
        F.struct(
            "vrm",
            "policy_nbr",
            "ppcc",
            "cou_code",
            "cou_description",
            F.date_format("eff_date", API_DATE_FORMAT).alias("eff_date"),
            F.date_format("exp_date", API_DATE_FORMAT).alias("exp_date"),
            "type",
            F.col("insurer_name").alias("insurer"),
            "auto_renewal",
            "cancel_lapse_ind",
            F.date_format("orig_eff_date", API_DATE_FORMAT).alias("orig_eff_date"),
            "usage_taxi_phv",
            "usage_goods",
            "usage_commercial",
            F.struct(
                F.col("ph_name").alias("name"),
                policyholder_dob_format("ph_dob").alias("dob"),
                F.col("ph_postcode").alias("postcode"),
            ).alias("policyholder"),
            F.struct(
                *[named_driver(index).alias(f"named_driver_{index}") for index in range(1, 7)]
            ).alias("named_drivers"),
            F.col("created_on").alias("create_date"),
            F.col("updated_on").alias("update_date"),
            F.date_format(F.current_timestamp(), "yyyy-MM-dd'T'HH:mm:ss.SSSXXX").alias(
                "upload_date"
            ),
        ).alias("payload"),
    )

    source_watermark = F.greatest(
        F.col("created_on"),
        F.coalesce(F.col("updated_on"), F.col("created_on")),
    )

    cosmos_documents = candidate_rows.select(
        F.to_json(document, options={"ignoreNullFields": "false"}).alias("document_json"),
        source_watermark.alias("source_watermark"),
    )

    sanitization_documents = (
        candidate_rows
        .select(
            cosmos_document_id.alias("document_id"),
            F.col("vrm").cast("string").alias("original_vrm"),
            sanitized_vrm.alias("sanitized_vrm"),
            F.col("policy_nbr").cast("string").alias("original_policy_nbr"),
            sanitized_policy_nbr.alias("sanitized_policy_nbr"),
            sanitization_required.alias("sanitization_required"),
        )
        .filter(F.col("sanitization_required"))
        .drop("sanitization_required")
    )

    return cosmos_documents, sanitization_documents
