# Databricks notebook source
import logging

from insurance_etl.config.settings import RuntimeSettings
from insurance_etl.notebook import read_widgets
from insurance_etl.orchestration.lane1 import run_lane1

logging.basicConfig(level=logging.INFO)

WIDGETS = (
    "pipeline_name",
    "source_catalog",
    "source_schema",
    "combined_source_schema",
    "personal_vehicle_table",
    "fleet_vehicle_table",
    "policy_table",
    "clu_category_table",
    "class_of_use_table",
    "policy_holder_table",
    "personal_named_driver_table",
    "fleet_named_driver_table",
    "customer_organisation_table",
    "customer_org_relation_table",
    "nav_insurer_family_table",
    "control_catalog",
    "control_schema",
    "watermark_table",
    "upload_audit_table",
    "upload_failure_table",
    # "watermark_table_location",
    # "upload_audit_table_location",
    "cosmos_endpoint",
    "cosmos_database",
    "cosmos_container",
    "cosmos_secret_scope",
    "cosmos_key_secret",
    "cosmos_write_partitions",
    "cosmos_max_concurrency",
    "cosmos_operation_buffer",
    "cosmos_retry_total",
)
values = read_widgets(dbutils, WIDGETS)
cosmos_credential = dbutils.secrets.get(
    scope=values["cosmos_secret_scope"],
    key=values["cosmos_key_secret"],
)
settings = RuntimeSettings.from_mapping(values, cosmos_credential=cosmos_credential)
metrics = run_lane1(spark, settings)
# print(metrics)
