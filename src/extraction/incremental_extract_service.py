from __future__ import annotations

from datetime import datetime, timezone

from databricks.connect import DatabricksSession
from pyspark.sql import DataFrame

from extraction.extract_query_builder import IncrementalExtractQuery
from watermark.watermark_service import WatermarkService


class IncrementalExtractService:
    """
    Lane 1 incremental extract service.

    Responsibility:
    - read the last successful watermark
    - extract candidates where created_on > watermark
    - select the latest valid record per VRM
    - validate and split valid vs rejected rows
    - return a flat publish-ready dataset
    """

    def __init__(
            self,
            spark: DatabricksSession,
            watermark_service: WatermarkService,
            extract_query_builder: IncrementalExtractQuery,
    ) -> None:
        self.spark = spark
        self.watermark_service = watermark_service
        self.extract_query_builder = extract_query_builder

    def run(self) -> DataFrame:
        """
        Execute the full incremental extract flow and return the publish-ready result.
        """
        print("Initilasing Incremental Extraction...")

        watermark = self._read_watermark()
        candidates_df = self._extract_candidate_rows(watermark=watermark)

        return candidates_df
    
    def _read_watermark(self) -> datetime:
        """
        Read the last successful watermark from the watermark service.
        """
        print("Reading watermark value...")

        watermark = self.watermark_service.read_last_watermark_value()
        # watermark = None

        if watermark is None:
            # Choose an initial lower bound appropriate for the first run.
            return datetime(1900, 1, 1, tzinfo=timezone.utc)

        return watermark
            

    def _extract_candidate_rows(self, watermark: datetime) -> DataFrame:
        """
        Pull incremental source rows where created_on is greater than the watermark.
        """
        print("Extracting rows from data source...")

        query = self.extract_query_builder.build_extract_query(watermark=watermark)
        candidate_rows_df = self.spark.sql(query)

        return candidate_rows_df
