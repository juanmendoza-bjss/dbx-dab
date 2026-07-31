from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

class IncrementalExtractQuery:
    """
    Responsible for building the extraction query based on the provided watermark.
    """

    TOKEN = "{{INCREMENTAL_FILTER}}"

    def __init__(self, sql_file_path: Path):
        self._sql_template = sql_file_path.read_text(encoding="utf-8")

    def build_extract_query(self, watermark: datetime) -> str:
        """
        Build the SQL for the incremental extract.
        If no watermark exists this becomes a full extract.
        """
        print(f"Building Incremental Extraction SQL query with {watermark} as checkpoint...")
        
        filter_timestamp = self._build_incremental_filter(watermark)

        return self._sql_template.replace(
            self.TOKEN,
            filter_timestamp
        )

    @staticmethod
    def _build_incremental_filter(watermark: datetime) -> str:

        watermark = watermark.astimezone(timezone.utc)

        timestamp = watermark.isoformat(timespec="milliseconds")

        return f"created_on > TIMESTAMP('{timestamp}')"