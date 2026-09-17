from __future__ import annotations

# from datetime import datetime, timezone
from datetime import datetime
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.sql import DataFrame

# COSMOS_TIMEZONE = "UTC"
COSMOS_TIMESTAMP_FORMAT = "yyyy-MM-dd'T'HH:mm:ss.SSSSSSxxx"
API_DATE_FORMAT = "yyyy-MM-dd"
SOURCE_COMPACT_DATE_FORMAT = "yyyyMMdd"
COSMOS_ID_DELIMITER = "-"
COSMOS_ILLEGAL_ID_CHARACTERS = r"[/\?#]"

# def format_dataset_version(value: datetime) -> str:
#     """Normalize an aware run timestamp to the UTC Cosmos ISO 8601 contract."""
#     if value.tzinfo is None or value.utcoffset() is None:
#         raise ValueError("dataset_version must include timezone information")
#     return value.astimezone(timezone.utc).isoformat(timespec="microseconds")


def build_cosmos_documents(
    candidate_rows: DataFrame,
    *,
    dataset_version: datetime,
) -> DataFrame:
    """Map SQL output to compact JSON while retaining the source watermark column."""
    from pyspark.sql import functions as F

    def cosmos_id_sanitation(column_name: str):
        """Replace characters that are illegal in a Cosmos DB item ID."""
        return F.regexp_replace(
            F.col(column_name).cast("string"),
            COSMOS_ILLEGAL_ID_CHARACTERS,
            COSMOS_ID_DELIMITER,
        )

    def api_date(column_name: str):
        """Convert source dates stored as YYYYMMDD strings to the API date format."""
        return F.date_format(
            F.expr(f"try_to_date(CAST(`{column_name}` AS STRING), '{SOURCE_COMPACT_DATE_FORMAT}')"),
            API_DATE_FORMAT,
        )

    def named_driver(index: int):
        return F.struct(
            F.col(f"nm_dr_{index}_name").alias("name"),
            api_date(f"nm_dr_{index}_dob").alias("dob"),
            F.col(f"nm_dr_{index}_excluded").alias("excluded"),
        )

    policy_for_id = cosmos_id_sanitation("policy_nbr")

    document = F.struct(
        F.concat_ws(COSMOS_ID_DELIMITER, "vrm", policy_for_id).alias("id"),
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
                api_date("ph_dob").alias("dob"),
                F.col("ph_postcode").alias("postcode"),
            ).alias("policyholder"),
            F.struct(
                *[named_driver(index).alias(f"named_driver_{index}") for index in range(1, 7)]
            ).alias("named_drivers"),
            F.date_format("created_on", COSMOS_TIMESTAMP_FORMAT).alias("create_date"),
            F.date_format("updated_on", COSMOS_TIMESTAMP_FORMAT).alias("update_date"),
            F.date_format(F.current_timestamp(), COSMOS_TIMESTAMP_FORMAT).alias("upload_date"),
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
