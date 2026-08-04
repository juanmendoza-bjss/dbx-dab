from __future__ import annotations

from pyspark.sql import DataFrame, functions as F


REQUIRED_SOURCE_COLUMNS = {
    "vrm",
    "insurance",
    "policy_nbr",
    "ppcc",
    "cou_code",
    "cou_description",
    "eff_date",
    "exp_date",
    "type",
    "insurer",
    "usage_taxi_phv",
    "usage_goods",
    "usage_business",
    "policyholder_name",
    "named_driver_1",
    "named_driver_2",
    "named_driver_3",
    "named_driver_4",
    "named_driver_5",
    "named_driver_6",
}

"""
NOTE:
The public functions in this module could be moved to a separate data validation module
if we want to separate the mapping logic from the validation logic. 
For now, they are kept together for simplicity.
"""

def _missing_columns(df: DataFrame) -> list[str]:
    return sorted(REQUIRED_SOURCE_COLUMNS.difference(df.columns))


def _assert_valid_vrm(df: DataFrame) -> None:
    """
    Fail fast if any row has a missing/blank VRM.
    The design expects VRM-aligned identity, so this field must exist before write.
    """
    invalid = (
        df.filter(F.col("vrm").isNull() | (F.length(F.trim(F.col("vrm"))) == 0))
        .select("vrm", "policy_nbr")
        .limit(1)
        .collect()
    )
    if invalid:
        raise ValueError(
            "Found at least one row with a missing or blank vrm. "
            "Validate or reject these rows before mapping to Cosmos."
        )


def build_cosmos_documents(candidate_rows_df: DataFrame) -> DataFrame:
    """
    Convert the flat insurance row into a Cosmos-style nested document.

    Output schema:
      - id: VRM-aligned document id
      - vrm
      - datasetVersion
      - payload: struct(...)
    """
    missing = _missing_columns(candidate_rows_df)
    if missing:
        raise KeyError(f"Source DataFrame is missing required columns: {missing}")

    _assert_valid_vrm(candidate_rows_df)

    cosmos_df = (
        candidate_rows_df
        .withColumn("id", F.col("vrm"))
        .withColumn(
            "datasetVersion",
            F.date_format(F.current_timestamp(), "yyyy-MM-dd HH:mm:ss"),
        )
        .select(
            "id",
            "vrm",
            "datasetVersion",
            F.struct(
                "vrm",
                "insurance",
                "policy_nbr",
                "ppcc",
                "cou_code",
                "cou_description",
                F.date_format(F.col("eff_date"), "yyyy-MM-dd").alias("eff_date"),
                F.date_format(F.col("exp_date"), "yyyy-MM-dd").alias("exp_date"),
                "type",
                "insurer",
                "usage_taxi_phv",
                "usage_goods",
                "usage_business",
                "policyholder_name",
                F.create_map(
                    F.lit("named_driver_1"), F.col("named_driver_1").cast("string"),
                    F.lit("named_driver_2"), F.col("named_driver_2").cast("string"),
                    F.lit("named_driver_3"), F.col("named_driver_3").cast("string"),
                    F.lit("named_driver_4"), F.col("named_driver_4").cast("string"),
                    F.lit("named_driver_5"), F.col("named_driver_5").cast("string"),
                    F.lit("named_driver_6"), F.col("named_driver_6").cast("string"),
                ).alias("named_drivers"),
            ).alias("payload"),
        )
    )

    return cosmos_df
