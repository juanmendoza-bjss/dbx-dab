from datetime import datetime, timezone
from unittest.mock import Mock

from insurance_etl.extraction.incremental import IncrementalExtractor
from insurance_etl.notebook import read_widgets


def test_extractor_passes_none_watermark_for_initial_load():
    spark = Mock()
    source = Mock()
    source.sql_parameters.return_value = {"source_catalog": "source"}

    IncrementalExtractor(spark, source).extract(None)

    assert spark.sql.call_args.kwargs["args"] == {
        "source_catalog": "source",
        "watermark_value": None,
    }


def test_extractor_passes_native_parameters_and_watermark():
    spark = Mock()
    source = Mock()
    source.sql_parameters.return_value = {"source_catalog": "source"}
    expected = Mock()
    spark.sql.return_value = expected

    watermark = datetime(2026, 1, 1, tzinfo=timezone.utc)

    assert IncrementalExtractor(spark, source).extract(watermark) is expected

    args = spark.sql.call_args.kwargs["args"]
    assert args == {
        "source_catalog": "source",
        "watermark_value": watermark,
    }
    assert ":watermark_value" in spark.sql.call_args.args[0]


def test_read_widgets_reads_only_requested_names():
    dbutils = Mock()
    dbutils.widgets.get.side_effect = [
        "value-one",
        "value-two",
    ]

    result = read_widgets(dbutils, ["one", "two"])

    assert result == {
        "one": "value-one",
        "two": "value-two",
    }
    assert dbutils.widgets.get.call_count == 2
    assert dbutils.widgets.get.call_args_list == [
        (("one",), {}),
        (("two",), {}),
    ]
