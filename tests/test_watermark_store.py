from datetime import datetime, timezone

import pytest

from insurance_etl.watermark.store import UnityCatalogWatermarkStore


class Result:
    def __init__(self, rows):
        self._rows = rows

    def collect(self):
        return self._rows


class SparkStub:
    def __init__(self, watermark=None):
        self.watermark = watermark
        self.calls = []

    def sql(self, query, args=None):
        self.calls.append((query, args))
        if "SELECT watermark_value" in query:
            rows = [] if self.watermark is None else [{"watermark_value": self.watermark}]
            return Result(rows)
        if "INSERT INTO" in query:
            self.watermark = args["watermark_value"]
        return Result([])


def test_commit_uses_compare_before_insert() -> None:
    previous = datetime(2026, 1, 1, tzinfo=timezone.utc)
    new = datetime(2026, 1, 2, tzinfo=timezone.utc)
    spark = SparkStub(previous)
    store = UnityCatalogWatermarkStore(spark, "catalog.schema.table", "pipeline")

    store.commit(previous_value=previous, new_value=new, run_id="run")

    assert spark.watermark == new
    assert any("INSERT INTO IDENTIFIER" in query for query, _ in spark.calls)


def test_commit_rejects_a_stale_run() -> None:
    latest = datetime(2026, 1, 3, tzinfo=timezone.utc)
    spark = SparkStub(latest)
    store = UnityCatalogWatermarkStore(spark, "catalog.schema.table", "pipeline")

    with pytest.raises(RuntimeError, match="changed during the run"):
        store.commit(
            previous_value=datetime(2026, 1, 1, tzinfo=timezone.utc),
            new_value=datetime(2026, 1, 2, tzinfo=timezone.utc),
            run_id="run",
        )
