from __future__ import annotations
import os
import json

from pathlib import Path
from datetime import datetime
from pyspark.sql import DataFrame, functions as F

class WatermarkService:
    """
    Minimal watermark service backed by a local JSON file.

    JSON shape:
    {
        "watermark": "2026-03-22T09:30:00.000+00:00"
    }

    Responsibilities:
    - read the watermark from a local JSON file
    - return None if no watermark is present
    - write a new watermark after a successful publish
    """

    def __init__(self, watermark_file: Path) -> None:
        self._watermark_file = watermark_file

    def read_last_watermark_value(self) -> datetime | None:
        if not self._watermark_file.exists():
            return None

        with self._watermark_file.open("r", encoding="utf-8") as file:
            data = json.load(file)

        watermark = data.get("watermark")

        return datetime.fromisoformat(watermark)

    def get_new_watermark_value(self, candidate_rows: DataFrame) -> datetime:
        if "created_on" not in candidate_rows.columns:
            raise ValueError("candidate rows dataframe must contain a 'created_on' column.")

        print("Getting new watermark value...")

        latest_row = (
            candidate_rows
            .select(F.col("created_on"))
            .where(F.col("created_on").isNotNull())
            .orderBy(F.col("created_on").desc())
            .limit(1)
            .collect()
        )

        new_watermark = latest_row[0]["created_on"]
        print(f"New watermark value is: {new_watermark}")

        return datetime.fromisoformat(str(new_watermark))

    def update_watermark(self, candidate_watermark: datetime) -> None:
        print("Updating watermark file with new value...")
        payload = self._build_watermark_payload(candidate_watermark)
        self._write_watermark_payload(payload)

    def _build_watermark_payload(self, candidate_watermark: datetime) -> dict:
        return {
            "watermark": candidate_watermark.isoformat(timespec="milliseconds")
        }

    def _write_watermark_payload(self, payload: dict) -> None:
        with self._watermark_file.open("w", encoding="utf-8") as file:
            json.dump(payload, file, indent=4)
            file.write("\n")

