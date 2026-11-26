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
) -> DataFrame:
    """Map SQL output to compact JSON while retaining the source watermark column."""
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

    # policy_for_id = cosmos_id_sanitation("policy_nbr")
    sanitized_vrm = sanitize_id_part("vrm")
    sanitized_policy_nbr = sanitize_id_part("policy_nbr")
    cosmos_document_id = F.concat_ws(
        "-",
        sanitized_vrm,
        sanitized_policy_nbr,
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

    return candidate_rows.select(
        F.to_json(document, options={"ignoreNullFields": "false"}).alias("document_json"),
        source_watermark.alias("source_watermark"),
    )
