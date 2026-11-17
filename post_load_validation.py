# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# dependencies = [
#   "azure-cosmos",
# ]
# ///
# MAGIC %md
# MAGIC ### Post-load validation
# MAGIC
# MAGIC 1. Select the correct environment.
# MAGIC 2. Enter the run-as `client_id` used to deploy the bundle.
# MAGIC 3. Copy the latest `source_watermark` and `target_watermark` from the audit table into the widgets.
# MAGIC 4. Copy the workflow start and finish times from the Workflow control menu into the widgets, keeping this format: `Nov 02, 2026, 02:36 PM`.
# MAGIC 5. Run all cells from the beginning.
# MAGIC 6. Review the reconciliation summary. Each source record should be marked `Match`; any `Missing` records require investigation.

# COMMAND ----------

# To remove all widgets
dbutils.widgets.removeAll()

# COMMAND ----------

dbutils.widgets.dropdown("aa_env", "dev", ["dev", "nonprod"], "Environment")
dbutils.widgets.text("aa_user_id", "jmendoza@mib.org.uk", "Runtime user ID")

dbutils.widgets.text("source_watermark_value", "", "Source Watermark value")
dbutils.widgets.text("target_watermark_value", "", "Target Watermark value")

dbutils.widgets.text("workflow_task_start", "", "Task run start")
dbutils.widgets.text("workflow_task_finish", "", "Task run finish")

user_id = dbutils.widgets.get("aa_user_id").strip()
env = dbutils.widgets.get("aa_env").strip()

# COMMAND ----------

# DBTITLE 1,Look up the audit history
from pyspark.sql import functions as F

audit_table_name = f"{env}_bronze.tpi_landing.insurance_cosmos_upload_audit"
audit_table_df = spark.table(audit_table_name).orderBy(F.col("created_on").desc())

display(audit_table_df.limit(100))

# Expose the latest run boundaries and metrics. The manually supplied
# watermark_value remains independent and is passed to the source SQL below.
latest_audit_row = audit_table_df.first()

latest_source_watermark = latest_audit_row["source_watermark"]
latest_target_watermark = latest_audit_row["target_watermark"]

print(f"Latest audit run: {latest_audit_row['run_id']}")
print(f"Latest source watermark value: {latest_source_watermark}")
print(f"Latest target watermark value: {latest_target_watermark}")

latest_audit_df = audit_table_df.limit(1)
display(
    latest_audit_df.select(
        "run_id",
        "pipeline_name",
        "lane",
        "source_watermark",
        "target_watermark",
        "attempted_rows",
        "succeeded_rows",
        "failed_rows",
        "status",
        "error_message",
        "created_on",
    )
)

# COMMAND ----------

# DBTITLE 1,Prepare the source extraction
import json

pre_run_watermark_value = dbutils.widgets.get("source_watermark_value").strip()
post_run_watermark_value = dbutils.widgets.get("target_watermark_value").strip()

sql_params_values = {
    "source_catalog": f"{env}_bronze",
    "source_schema": "nav_mipd",
    "combined_source_schema": "nav_combined",
    "clu_category_table": "lookupclucategory",
    "class_of_use_table": "lookupclassofuse",
    "customer_organisation_table": "customerorganisation",
    "customer_org_relation_table": "customerorgrelation",
    "nav_insurer_family_table": "lookupnavinsfamily",
    "policy_table": "policiespolicy",
    "policy_holder_table": "policiespolicyholder",
    "personal_vehicle_table": "policiespersonalvehicle",
    "fleet_vehicle_table": "policiesfleetvehicle",
    "personal_named_driver_table": "policiespersonalnamedriver",
    "fleet_named_driver_table": "policiesfleetnamedriver",
}

sql_params_values["watermark_value"] = pre_run_watermark_value
query_args = sql_params_values

print(json.dumps(query_args, indent=4))

# COMMAND ----------

# DBTITLE 1,Run the same source extract used by the publisher
from datetime import datetime, timezone
from pathlib import Path

WORKFLOW_TIMESTAMP_INPUT_FORMAT = "%b %d, %Y, %I:%M %p"
COSMOS_TIMESTAMP_FORMAT = "yyyy-MM-dd'T'HH:mm:ss.SSSSSSxxx"
# The publishing application sets Spark's session timezone to UTC before it
# formats payload.update_date. The UI value has no timezone, so interpret it
# as UTC as well.
WORKFLOW_INPUT_TIMEZONE = timezone.utc

sql_file_root = Path(
    f"/Workspace/Users/{user_id}/.bundle/navigate-to-cosmos-data-publisher/{env}/files/src/insurance_etl/sql/delta_ingestion.sql"
)

if not sql_file_root.exists():
    raise FileNotFoundError(
        f"Could not find the source extraction SQL: {sql_file_root}"
    )

query_text = sql_file_root.read_text(encoding="utf-8")
delta_ingestion_df = spark.sql(query_text, args=query_args)

# Use the latest target watermark as the upper boundary.
load_window_df = delta_ingestion_df.where(
        F.greatest(
            F.col("created_on"),
            F.coalesce(F.col("updated_on"), F.col("created_on")),
        )
        <= F.lit(post_run_watermark_value)
    )

expected_source_rows = load_window_df.count()
delta_load_total_records = expected_source_rows
print(f"Source extract: {delta_load_total_records:,} rows")

attempted_rows = int(latest_audit_row["attempted_rows"] or 0)
succeeded_rows = int(latest_audit_row["succeeded_rows"] or 0)
failed_rows = int(latest_audit_row["failed_rows"] or 0)
source_count_matches_audit = delta_load_total_records == attempted_rows

print(f"Latest audit attempted rows: {attempted_rows:,}")
print(f"Latest audit succeeded rows: {succeeded_rows:,}")
print(f"Latest audit failed rows: {failed_rows:,}")
print(f"Source count matches latest audit attempted rows: {source_count_matches_audit}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### COSMOS ITEMS VALIDATION
# MAGIC
# MAGIC The following cells build the expected Cosmos IDs from the source extract
# MAGIC and compare them with the items currently present in Cosmos. The Cosmos
# MAGIC credential is read from a Databricks secret; no account key is stored here.

# COMMAND ----------

# MAGIC %pip install azure-cosmos

# COMMAND ----------

# DBTITLE 1,Connect to Cosmos
from azure.cosmos import CosmosClient

cosmos_endpoint = f"https://tpi-{env}-cosdb.documents.azure.com:443/"
cosmos_database_name = "tpi-service-db"
cosmos_container_name = "tpi-latest-vehicle-policies"
cosmos_secret_scope = f"tpi-{env}-cosmos"
cosmos_secret_key = f"tpi-{env}-cosdb-key"

cosmos_credential = dbutils.secrets.get(
    scope=cosmos_secret_scope,
    key=cosmos_secret_key,
)
client = CosmosClient(cosmos_endpoint, credential=cosmos_credential)
container = client.get_database_client(cosmos_database_name).get_container_client(
    cosmos_container_name
)

# COMMAND ----------

# DBTITLE 1,Build expected Cosmos IDs
expected_ids_df = (
    load_window_df
    .select(
        F.upper(F.regexp_replace(F.col("vrm").cast("string"), " ", "")).alias("vrm"),
        F.col("policy_nbr").cast("string").alias("policy_nbr"),
    )
    .withColumn(
        "cosmos_id",
        F.concat_ws(
            "-",
            F.col("vrm"),
            F.regexp_replace(
                F.col("policy_nbr").cast("string"),
                r"[/\?#]",
                "-",
            ),
        ),
    )
)

display(expected_ids_df.limit(100))

duplicate_ids_df = (
    expected_ids_df.groupBy("cosmos_id")
    .count()
    .where(F.col("count") > 1)
)
duplicate_id_count = duplicate_ids_df.count()
expected_distinct_ids = expected_ids_df.select("cosmos_id").distinct().count()

print(f"Expected source rows: {expected_source_rows:,}")
print(f"Expected distinct Cosmos IDs: {expected_distinct_ids:,}")
print(f"Duplicate Cosmos IDs: {duplicate_id_count:,}")

if duplicate_id_count:
    display(duplicate_ids_df.orderBy(F.col("count").desc()))

# COMMAND ----------

# DBTITLE 1,Read expected items from Cosmos by ID and update_date
from datetime import timedelta

workflow_start_text = dbutils.widgets.get("workflow_task_start").strip()
workflow_finish_text = dbutils.widgets.get("workflow_task_finish").strip()
if not workflow_start_text or not workflow_finish_text:
    raise ValueError(
        "Set workflow_task_start and workflow_task_finish before running the "
        "Cosmos reconciliation."
    )

def parse_workflow_timestamp(value: str, label: str) -> datetime:
    parsed = datetime.strptime(value.strip(), WORKFLOW_TIMESTAMP_INPUT_FORMAT)
    return parsed.replace(tzinfo=WORKFLOW_INPUT_TIMEZONE).astimezone(timezone.utc)

workflow_start = parse_workflow_timestamp(workflow_start_text, "workflow_task_start")
workflow_finish_input = parse_workflow_timestamp(
    workflow_finish_text,
    "workflow_task_finish",
)
if workflow_start > workflow_finish_input:
    raise ValueError("workflow_task_start must not be later than workflow_task_finish")

# The UI value has minute precision. Make the upper bound inclusive for the
# complete minute entered by the user, including all seconds and microseconds.
workflow_finish = workflow_finish_input + timedelta(minutes=1) - timedelta(
    microseconds=1
)

upload_date_start = workflow_start.isoformat(timespec="microseconds")
upload_date_finish = workflow_finish.isoformat(timespec="microseconds")
print(f"Cosmos payload.upload_date lower bound: {upload_date_start}")
print(f"Cosmos payload.upload_date upper bound: {upload_date_finish}")

# Query Cosmos once for each distinct expected ID. The application stores
# upload_date inside payload and formats it as an ISO timestamp, so the string
# comparison is safe when all bounds use the same UTC representation.
distinct_expected_rows = (
    expected_ids_df
    .select("vrm", "policy_nbr", "cosmos_id")
    .distinct()
    .collect()
)
found_ids: set[str] = set()

for expected_row in distinct_expected_rows:
    results = container.query_items(
        query="""
            SELECT c.id
            FROM c
            WHERE c.id = @cosmos_id
              AND c.payload.upload_date >= @upload_date_start
              AND c.payload.upload_date <= @upload_date_finish
        """,
        parameters=[
            {"name": "@cosmos_id", "value": expected_row["cosmos_id"]},
            {"name": "@upload_date_start", "value": upload_date_start},
            {"name": "@upload_date_finish", "value": upload_date_finish},
        ],
        enable_cross_partition_query=True,
    )
    if next(iter(results), None) is not None:
        found_ids.add(expected_row["cosmos_id"])

expected_id_set = {row["cosmos_id"] for row in distinct_expected_rows}
missing_ids = expected_id_set - found_ids

if found_ids:
    found_ids_df = spark.createDataFrame(
        [(cosmos_id, True) for cosmos_id in found_ids],
        ["cosmos_id", "cosmos_found"],
    )
else:
    found_ids_df = spark.createDataFrame(
        [],
        expected_ids_df.select(
            F.col("cosmos_id").cast("string").alias("cosmos_id")
        ).schema.add("cosmos_found", "boolean"),
    )

reconciliation_df = (
    expected_ids_df
    .join(found_ids_df, on="cosmos_id", how="left")
    .withColumn(
        "reconciliation_result",
        F.when(F.col("cosmos_found") == True, F.lit("Match"))
        .otherwise(F.lit("Missing")),
    )
    .withColumn("upload_date_start", F.lit(upload_date_start))
    .withColumn("upload_date_finish", F.lit(upload_date_finish))
    .drop("cosmos_found")
)

display(reconciliation_df)

reconciliation_summary = reconciliation_df.groupBy("reconciliation_result").count()
display(reconciliation_summary)

validation_summary = spark.createDataFrame(
    [
        (
            pre_run_watermark_value or None,
            expected_source_rows,
            expected_distinct_ids,
            len(found_ids),
            len(missing_ids),
            duplicate_id_count,
            latest_audit_row["attempted_rows"],
            latest_audit_row["succeeded_rows"],
            latest_audit_row["failed_rows"],
            latest_audit_row["status"],
        )
    ],
    [
        "watermark_value",
        "expected_source_rows",
        "expected_distinct_ids",
        "cosmos_found_ids",
        "missing_ids",
        "duplicate_source_ids",
        "latest_audit_attempted_rows",
        "latest_audit_succeeded_rows",
        "latest_audit_failed_rows",
        "latest_audit_status",
    ],
)
display(validation_summary)

print(f"Missing Cosmos IDs: {len(missing_ids):,}")