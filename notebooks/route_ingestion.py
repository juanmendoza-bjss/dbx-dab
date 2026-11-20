# Databricks notebook source
"""Choose the initial-load or hourly-ingestion branch for the workflow."""

import logging

from insurance_etl.config.settings import ControlTables
from insurance_etl.notebook import read_widgets


logging.basicConfig(level=logging.INFO)
LOGGER = logging.getLogger("route_ingestion")

# COMMAND ----------
WIDGETS = (
    "pipeline_name",
    "control_catalog",
    "control_schema",
    "watermark_table",
    "upload_audit_table",
    "upload_failure_table",
)

values = read_widgets(dbutils, WIDGETS)

# COMMAND ----------
def read_watermark_state(
    spark_session,
    *,
    table_name: str,
    pipeline_name: str,
) -> tuple[bool, object]:
    """Return whether a row exists and its watermark value in one query."""
    rows = spark_session.sql(
        """
        SELECT watermark_value
        FROM IDENTIFIER(:table_name)
        WHERE pipeline_name = :pipeline_name
        ORDER BY created_on DESC
        LIMIT 1
        """,
        args={
            "table_name": table_name,
            "pipeline_name": pipeline_name,
        },
    ).collect()
    if not rows:
        return False, None
    return True, rows[0]["watermark_value"]


control = ControlTables(
    catalog=values["control_catalog"],
    schema=values["control_schema"],
    watermark_table=values["watermark_table"],
    upload_audit_table=values["upload_audit_table"],
    upload_failure_table=values["upload_failure_table"],
)

has_watermark_record, latest_watermark = read_watermark_state(
    spark,
    table_name=control.watermark_fqn,
    pipeline_name=values["pipeline_name"],
)

if has_watermark_record and latest_watermark is None:
    raise RuntimeError(
        "Invalid watermark state: a watermark record exists, but "
        "watermark_value is NULL. The workflow cannot select initial-load "
        "or hourly-ingestion processing."
    )

is_initial_load = not has_watermark_record

dbutils.jobs.taskValues.set(
    key="is_initial_load",
    value=is_initial_load,
)

LOGGER.info(
    "Ingestion route selected pipeline=%s is_initial_load=%s "
    "has_watermark_record=%s latest_watermark=%s",
    values["pipeline_name"],
    is_initial_load,
    has_watermark_record,
    latest_watermark,
)
