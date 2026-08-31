from __future__ import annotations

from datetime import datetime
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.sql import DataFrame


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
        F.lit(dataset_version.isoformat()).alias("datasetVersion"),
        F.struct(
            "vrm",
            "insurance",
            "policy_nbr",
            "ppcc",
            "cou_code",
            "cou_description",
            F.date_format("eff_date", "yyyy-MM-dd").alias("eff_date"),
            F.date_format("exp_date", "yyyy-MM-dd").alias("exp_date"),
            "type",
            "insurer",
            "usage_taxi_phv",
            "usage_goods",
            "usage_business",
            "policyholder_name",
            F.struct(
                "named_driver_1",
                "named_driver_2",
                "named_driver_3",
                "named_driver_4",
                "named_driver_5",
                "named_driver_6",
            ).alias("named_drivers"),
        ).alias("payload"),
    )

    return candidate_rows.select(
        F.to_json(document, options={"ignoreNullFields": "false"}).alias("document_json"),
        F.col("created_on"),
    )
