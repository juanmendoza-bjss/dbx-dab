from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession

from config.cosmos_settings import CosmosSettings
# from mapping.cosmos_document import build_cosmos_documents


class CosmosWriter:
    """
    Minimal Cosmos writer for the current goal:
    map source rows to Cosmos documents and upsert them.

    Runtime profiles and throughput tuning can be added later
    without changing the external API.
    """

    def __init__(self, spark: SparkSession, settings: CosmosSettings) -> None:
        self._spark = spark
        self._settings = settings

    def write(self, candidate_rows_df: DataFrame) -> None:
        # cosmos_df = build_cosmos_documents(candidate_rows_df)

        options = {
            **self._settings.connector_options(),
            "spark.cosmos.write.strategy": "ItemOverwrite",
        }

        (
            candidate_rows_df.write
            .format("cosmos.oltp")
            .options(**options)
            .mode("append")
            .save()
        )