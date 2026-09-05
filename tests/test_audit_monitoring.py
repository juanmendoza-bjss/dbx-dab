from insurance_etl.audit.monitoring import (
    failed_runs_query,
    no_data_runs_query,
    partial_failures_query,
    stale_watermarks_query,
)


def test_failed_runs_query_filters_recent_failed_runs():
    query = failed_runs_query()

    assert "IDENTIFIER(:audit_table)" in query
    assert "status = 'FAILED'" in query
    assert "INTERVAL 2 HOURS" in query


def test_partial_failures_query_filters_failed_upserts():
    query = partial_failures_query()

    assert "failed_rows > 0" in query
    assert "IDENTIFIER(:audit_table)" in query
    assert "ORDER BY created_on DESC" in query


def test_stale_watermarks_query_groups_by_pipeline():
    query = stale_watermarks_query()

    assert "IDENTIFIER(:watermark_table)" in query
    assert "GROUP BY pipeline_name" in query
    assert "MAX(created_on)" in query
    assert "INTERVAL 2 HOURS" in query


def test_no_data_runs_query_filters_recent_no_data_runs():
    query = no_data_runs_query()

    assert "status = 'NO_DATA'" in query
    assert "IDENTIFIER(:audit_table)" in query
    assert "INTERVAL 2 HOURS" in query
