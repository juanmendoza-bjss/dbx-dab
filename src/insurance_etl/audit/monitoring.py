"""SQL definitions for operational monitoring of Lane 1."""

from __future__ import annotations


def failed_runs_query() -> str:
    """Return audit rows for recent failed pipeline runs."""
    return """
        SELECT *
        FROM IDENTIFIER(:audit_table)
        WHERE status = 'FAILED'
          AND created_on >= current_timestamp() - INTERVAL 2 HOURS
        ORDER BY created_on DESC
    """


def partial_failures_query() -> str:
    """Return recent runs where one or more Cosmos upserts failed."""
    return """
        SELECT *
        FROM IDENTIFIER(:audit_table)
        WHERE failed_rows > 0
          AND created_on >= current_timestamp() - INTERVAL 2 HOURS
        ORDER BY created_on DESC
    """


def stale_watermarks_query() -> str:
    """Return pipelines whose latest successful watermark is too old."""
    return """
        SELECT pipeline_name, MAX(created_on) AS last_success_time
        FROM IDENTIFIER(:watermark_table)
        GROUP BY pipeline_name
        HAVING MAX(created_on) < current_timestamp() - INTERVAL 2 HOURS
        ORDER BY last_success_time
    """


def no_data_runs_query() -> str:
    """Return recent runs that produced no documents."""
    return """
        SELECT *
        FROM IDENTIFIER(:audit_table)
        WHERE status = 'NO_DATA'
          AND created_on >= current_timestamp() - INTERVAL 2 HOURS
        ORDER BY created_on DESC
    """
