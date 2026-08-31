from __future__ import annotations

from datetime import datetime
from importlib.resources import files
from typing import TYPE_CHECKING

from insurance_etl.config.settings import SourceTables

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession


class IncrementalExtractor:
    """Runs the Lane 1 SELECT with native Spark SQL parameter binding."""

    def __init__(self, spark: SparkSession, source_tables: SourceTables) -> None:
        self._spark = spark
        self._source_tables = source_tables

    def extract(self, watermark: datetime | None) -> DataFrame:
        query = files("insurance_etl.sql").joinpath("lane1_extract.sql").read_text("utf-8")
        parameters: dict[str, object] = self._source_tables.sql_parameters()
        parameters["watermark_value"] = watermark
        return self._spark.sql(query, args=parameters)
