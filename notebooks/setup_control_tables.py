# Databricks notebook source
from insurance_etl.config.settings import ControlTables
from insurance_etl.notebook import read_widgets
from insurance_etl.orchestration.setup import ensure_control_tables

WIDGETS = (
    "pipeline_name",
    "control_catalog",
    "control_schema",
    "watermark_table",
    "upload_audit_table",
    "upload_failure_table",
    # "watermark_table_location",
    # "upload_audit_table_location",
)
values = read_widgets(dbutils, WIDGETS)
control = ControlTables(
    catalog=values["control_catalog"],
    schema=values["control_schema"],
    watermark_table=values["watermark_table"],
    upload_audit_table=values["upload_audit_table"],
    upload_failure_table=values["upload_failure_table"],
    # watermark_location=values["watermark_table_location"],
    # upload_audit_location=values["upload_audit_table_location"],
)
ensure_control_tables(spark, control, pipeline_name=values["pipeline_name"])
print(f"Control tables are ready in {control.catalog}.{control.schema}")
print(f"Upload failure table: {control.upload_failure_fqn}")
