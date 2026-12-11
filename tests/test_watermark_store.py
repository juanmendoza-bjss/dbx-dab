from datetime import datetime, timedelta, timezone
from typing import Any

import pytest

from insurance_etl.watermark.store import UnityCatalogWatermarkStore


class Result:
    def __init__(self, rows):
        self._rows = rows

    def collect(self):
        return self._rows


class SparkStub:
    def __init__(self, watermark=None, history=None):
        self.watermark = watermark
        self.history = history
        self.calls: list[tuple[str, dict[str, Any] | None]] = []

    def sql(self, query: str, args: dict[str, Any] | None = None) -> Result:
        self.calls.append((query, args))
        if "SELECT watermark_value" in query:
            history = self.history
            if history is None:
                history = [] if self.watermark is None else [self.watermark]
            rows = [{"watermark_value": value} for value in history]
            if "LIMIT 1" in query:
                rows = rows[:1]
            elif "LIMIT 2" in query:
                rows = rows[:2]
            return Result(rows)
        if "INSERT INTO" in query:
            if args is None:
                raise AssertionError("INSERT statements require SQL arguments")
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


def test_read_returns_none_when_pipeline_has_no_history() -> None:
    store = UnityCatalogWatermarkStore(SparkStub(), "catalog.schema.table", "pipeline")

    assert store.read() is None


def test_read_ingestion_start_returns_second_latest_watermark() -> None:
    latest = datetime(2026, 1, 3, tzinfo=timezone.utc)
    previous = datetime(2026, 1, 2, tzinfo=timezone.utc)
    oldest = datetime(2026, 1, 1, tzinfo=timezone.utc)
    store = UnityCatalogWatermarkStore(
        SparkStub(history=[latest, previous, oldest]),
        "catalog.schema.table",
        "pipeline",
    )

    assert store.read_latest() == latest
    assert store.read_ingestion_start() == previous


def test_read_ingestion_start_uses_one_hour_lookback_for_single_watermark() -> None:
    only = datetime(2026, 1, 1, tzinfo=timezone.utc)
    store = UnityCatalogWatermarkStore(
        SparkStub(history=[only]),
        "catalog.schema.table",
        "pipeline",
    )

    assert store.read_ingestion_start() == only - timedelta(hours=1)


def test_initial_commit_accepts_no_previous_watermark() -> None:
    new = datetime(2026, 1, 2, tzinfo=timezone.utc)
    spark = SparkStub()
    store = UnityCatalogWatermarkStore(spark, "catalog.schema.table", "pipeline")

    store.commit(previous_value=None, new_value=new, run_id="run")

    assert spark.watermark == new


def test_commit_rejects_watermark_moving_backwards() -> None:
    previous = datetime(2026, 1, 2, tzinfo=timezone.utc)
    spark = SparkStub(previous)
    store = UnityCatalogWatermarkStore(spark, "catalog.schema.table", "pipeline")

    with pytest.raises(ValueError, match="cannot move backwards"):
        store.commit(
            previous_value=previous,
            new_value=datetime(2026, 1, 1, tzinfo=timezone.utc),
            run_id="run",
        )


def test_commit_passes_checkpoint_arguments_to_spark() -> None:
    previous = datetime(2026, 1, 1, tzinfo=timezone.utc)
    new = datetime(2026, 1, 2, tzinfo=timezone.utc)
    spark = SparkStub(previous)
    store = UnityCatalogWatermarkStore(spark, "catalog.schema.table", "pipeline")

    store.commit(previous_value=previous, new_value=new, run_id="run-1")

    insert_args = next(args for query, args in spark.calls if "INSERT INTO" in query)
    assert insert_args == {
        "table_name": "catalog.schema.table",
        "pipeline_name": "pipeline",
        "watermark_value": new,
        "run_id": "run-1",
        "previous_value": previous,
    }


def test_commit_compares_latest_checkpoint_separately_from_window_start() -> None:
    latest = datetime(2026, 1, 2, tzinfo=timezone.utc)
    window_start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    new = datetime(2026, 1, 3, tzinfo=timezone.utc)
    spark = SparkStub(latest)
    store = UnityCatalogWatermarkStore(spark, "catalog.schema.table", "pipeline")

    store.commit(
        previous_value=window_start,
        new_value=new,
        run_id="run-1",
        expected_latest_value=latest,
    )

    insert_args = next(args for query, args in spark.calls if "INSERT INTO" in query)
    assert insert_args["previous_value"] == window_start
