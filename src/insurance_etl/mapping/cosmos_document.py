from __future__ import annotations

# from datetime import datetime, timezone
from datetime import datetime
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.sql import DataFrame

# COSMOS_TIMEZONE = "UTC"
COSMOS_TIMESTAMP_FORMAT = "yyyy-MM-dd'T'HH:mm:ss.SSSSSSxxx"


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

    document = F.struct(
        F.col("vrm").alias("id"),
        F.col("vrm"),
        # F.lit(format_dataset_version(dataset_version)).alias("datasetVersion"),
        F.lit(dataset_version.isoformat()).alias("datasetVersion"),
        F.struct(
            "vrm",
            F.lit("Y").alias("insurance"),
            "policy_nbr",
            "ppcc",
            "cou_code",
            "cou_description",
            F.date_format("eff_date", "yyyy-MM-dd").alias("eff_date"),
            F.date_format("exp_date", "yyyy-MM-dd").alias("exp_date"),
            "type",
            F.col("insurer_name").alias("insurer"),
            "usage_taxi_phv",
            "usage_goods",
            F.col("usage_commercial").alias("usage_business"),
            F.col("ph_name").alias("policyholder_name"),
            F.struct(
                F.col("nm_dr_1_name").alias("named_driver_1"),
                F.col("nm_dr_2_name").alias("named_driver_2"),
                F.col("nm_dr_3_name").alias("named_driver_3"),
                F.col("nm_dr_4_name").alias("named_driver_4"),
                F.col("nm_dr_5_name").alias("named_driver_5"),
                F.col("nm_dr_6_name").alias("named_driver_6"),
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
