# Databricks notebook source
"""Standalone POC for a driver-side asynchronous Cosmos upload.

This notebook intentionally has no imports from the insurance-etl wheel. It is
for proving the Option A execution path only. It reads a parameterised SQL file,
maps the resulting rows to the existing Cosmos document contract, and uploads
documents from the notebook driver using the existing Databricks service
credential.

The notebook is intentionally limited to hourly delta ingestion. It requires
an existing watermark and commits the new watermark only after every Cosmos
upsert in the batch succeeds.
"""

import asyncio
import json
import logging
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable
from uuid import uuid4

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


logging.basicConfig(level=logging.INFO)
LOGGER = logging.getLogger("cosmos_option_a_poc_standalone")


# COMMAND ----------
# Widgets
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
    "cosmos_endpoint",
    "cosmos_database",
    "cosmos_container",
    "cosmos_service_credential_name",
    "sql_workspace_path",
    "poc_batch_size",
    "poc_max_concurrency",
)


def read_widget_values(dbutils_object: Any) -> dict[str, str]:
    """Read only the declared notebook parameters."""
    return {name: dbutils_object.widgets.get(name) for name in WIDGETS}


def positive_int(values: dict[str, str], name: str, default: int) -> int:
    """Read a positive integer setting and fail clearly for invalid values."""
    raw_value = values.get(name, "").strip()
    value = int(raw_value) if raw_value else default
    if value < 1:
        raise ValueError(f"{name} must be greater than zero")
    return value


values = read_widget_values(dbutils)

# COMMAND ----------
# Watermark access
def fully_qualified_table(catalog: str, schema: str, table: str) -> str:
    """Build a Unity Catalog table identifier from separately supplied names."""
    for value, label in ((catalog, "catalog"), (schema, "schema"), (table, "table")):
        if not value.strip():
            raise ValueError(f"{label} cannot be blank")
    return f"{catalog}.{schema}.{table}"


def read_latest_watermark(
    spark_session: Any,
    *,
    table_name: str,
    pipeline_name: str,
) -> datetime | None:
    """Read the latest successful watermark without changing checkpoint state."""
    rows = spark_session.sql(
        """
        SELECT watermark_value
        FROM IDENTIFIER(:table_name)
        WHERE pipeline_name = :pipeline_name
        ORDER BY created_on DESC
        LIMIT 1
        """,
        args={"table_name": table_name, "pipeline_name": pipeline_name},
    ).collect()
    return rows[0]["watermark_value"] if rows else None


watermark_table = fully_qualified_table(
    values["control_catalog"],
    values["control_schema"],
    values["watermark_table"],
)
latest_watermark = read_latest_watermark(
    spark,
    table_name=watermark_table,
    pipeline_name=values["pipeline_name"],
)
LOGGER.info("Latest successful watermark: %s", latest_watermark)
if latest_watermark is None:
    raise RuntimeError(
        "Hourly POC cannot run because the watermark store has no prior "
        "successful watermark"
    )

# COMMAND ----------
# SQL loading and parameter binding
def read_workspace_sql(sql_path: str) -> str:
    """Read a parameterised SQL query from a Databricks workspace file."""
    path = sql_path.strip()
    if not path:
        raise ValueError("sql_workspace_path is required")
    if not path.lower().endswith(".sql"):
        raise ValueError("sql_workspace_path must point to a .sql file")
    return Path(path).read_text(encoding="utf-8")


def build_sql_parameters(
    runtime_values: dict[str, str],
    watermark: datetime | None,
) -> dict[str, object]:
    """Build all named parameters expected by the existing Lane 1 SQL query."""
    parameter_names = (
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
    )
    parameters: dict[str, object] = {
        name: runtime_values[name].strip() for name in parameter_names
    }
    parameters["watermark_value"] = watermark
    return parameters


sql_text = read_workspace_sql(values["sql_workspace_path"])
sql_parameters = build_sql_parameters(values, latest_watermark)
candidates = spark.sql(sql_text, args=sql_parameters)
LOGGER.info("Candidate schema: %s", candidates.schema.simpleString())

# COMMAND ----------
# Existing Cosmos document contract, reproduced locally for this POC.
COSMOS_TIMESTAMP_FORMAT = "yyyy-MM-dd'T'HH:mm:ss.SSSSSSxxx"
API_DATE_FORMAT = "yyyy-MM-dd"
SOURCE_COMPACT_DATE_FORMAT = "yyyyMMdd"
COSMOS_ID_DELIMITER = "-"
COSMOS_ILLEGAL_ID_CHARACTERS = r"[/\?#]"


def sanitized_cosmos_id(column_name: str):
    """Replace characters that are illegal in a Cosmos item id."""
    return F.regexp_replace(
        F.col(column_name).cast("string"),
        COSMOS_ILLEGAL_ID_CHARACTERS,
        COSMOS_ID_DELIMITER,
    )


def api_date(column_name: str):
    """Convert source YYYYMMDD values to the API YYYY-MM-DD format."""
    return F.date_format(
        F.expr(
            f"try_to_date(CAST(`{column_name}` AS STRING), "
            f"'{SOURCE_COMPACT_DATE_FORMAT}')"
        ),
        API_DATE_FORMAT,
    )


def named_driver(index: int):
    """Build one named-driver object in the existing document shape."""
    return F.struct(
        F.col(f"nm_dr_{index}_name").alias("name"),
        api_date(f"nm_dr_{index}_dob").alias("dob"),
        F.col(f"nm_dr_{index}_excluded").alias("excluded"),
    )


def map_to_cosmos_documents(
    candidate_rows: DataFrame,
    *,
    dataset_version: datetime,
) -> DataFrame:
    """Map extraction rows to the established document_json contract."""
    policy_for_id = sanitized_cosmos_id("policy_nbr")
    document = F.struct(
        F.concat_ws(COSMOS_ID_DELIMITER, "vrm", policy_for_id).alias("id"),
        F.col("vrm"),
        F.col("policy_nbr"),
        F.lit(dataset_version.isoformat()).alias("datasetVersion"),
        F.struct(
            "vrm",
            "policy_nbr",
            "ppcc",
            "cou_code",
            "cou_description",
            F.date_format("eff_date", API_DATE_FORMAT).alias("eff_date"),
            F.date_format("exp_date", API_DATE_FORMAT).alias("exp_date"),
            "type",
            F.col("insurer_name").alias("insurer"),
            "auto_renewal",
            "cancel_lapse_ind",
            F.date_format("orig_eff_date", API_DATE_FORMAT).alias("orig_eff_date"),
            "usage_taxi_phv",
            "usage_goods",
            "usage_commercial",
            F.struct(
                F.col("ph_name").alias("name"),
                api_date("ph_dob").alias("dob"),
                F.col("ph_postcode").alias("postcode"),
            ).alias("policyholder"),
            F.struct(
                *[
                    named_driver(index).alias(f"named_driver_{index}")
                    for index in range(1, 7)
                ]
            ).alias("named_drivers"),
            F.date_format("created_on", COSMOS_TIMESTAMP_FORMAT).alias("create_date"),
            F.date_format("updated_on", COSMOS_TIMESTAMP_FORMAT).alias("update_date"),
            F.date_format(F.current_timestamp(), COSMOS_TIMESTAMP_FORMAT).alias("upload_date"),
        ).alias("payload"),
    )
    source_watermark = F.greatest(
        F.col("created_on"),
        F.coalesce(F.col("updated_on"), F.col("created_on")),
    )
    return candidate_rows.select(
        F.to_json(document, options={"ignoreNullFields": "false"}).alias("document_json"),
        source_watermark.alias("source_watermark"),
    )


documents = map_to_cosmos_documents(
    candidates,
    dataset_version=datetime.now(timezone.utc),
)

# COMMAND ----------
# Driver-side asynchronous Cosmos upload
def batches(items: Iterable[dict[str, Any]], size: int):
    """Yield bounded batches without retaining the complete source dataset."""
    batch: list[dict[str, Any]] = []
    for item in items:
        batch.append(item)
        if len(batch) >= size:
            yield batch
            batch = []
    if batch:
        yield batch


async def upload_batch(
    container: Any,
    documents_batch: list[dict[str, Any]],
    *,
    semaphore: asyncio.Semaphore,
) -> list[tuple[bool, float, str | None]]:
    """Upsert one bounded batch and return per-document outcomes."""
    async def upload_one(document: dict[str, Any]):
        charge = 0.0

        def response_hook(headers: dict[str, str], _result: object) -> None:
            nonlocal charge
            charge = float(headers.get("x-ms-request-charge", 0.0))

        try:
            async with semaphore:
                await container.upsert_item(
                    document,
                    partition_key=document.get("vrm"),
                    response_hook=response_hook,
                )
            return True, charge, None
        except Exception as exc:
            return False, charge, f"{type(exc).__name__}: {exc}"

    return await asyncio.gather(*(upload_one(document) for document in documents_batch))


async def upload_from_driver(
    document_iterator: Iterable[Any],
    *,
    credential: Any,
    endpoint: str,
    database_name: str,
    container_name: str,
    batch_size: int,
    max_concurrency: int,
) -> dict[str, Any]:
    """Use one driver-side async Cosmos client for the complete upload."""
    from azure.cosmos.aio import CosmosClient

    semaphore = asyncio.Semaphore(max_concurrency)
    batch_metrics: list[dict[str, Any]] = []
    max_source_watermark: datetime | None = None
    started = time.perf_counter()

    async with CosmosClient(endpoint, credential=credential) as client:
        container = client.get_database_client(database_name).get_container_client(
            container_name
        )
        for rows in batches(
            (
                {
                    "document": json.loads(row["document_json"]),
                    "source_watermark": row["source_watermark"],
                }
                for row in document_iterator
            ),
            batch_size,
        ):
            documents_batch = [row["document"] for row in rows]
            for row in rows:
                candidate_watermark = row["source_watermark"]
                if candidate_watermark is not None and (
                    max_source_watermark is None
                    or candidate_watermark > max_source_watermark
                ):
                    max_source_watermark = candidate_watermark

            outcomes = await upload_batch(
                container,
                documents_batch,
                semaphore=semaphore,
            )
            batch_attempted = len(outcomes)
            batch_succeeded = 0
            batch_failed = 0
            batch_request_charge = 0.0
            batch_errors: list[str] = []
            for succeeded, charge, error in outcomes:
                batch_request_charge += charge
                if succeeded:
                    batch_succeeded += 1
                else:
                    batch_failed += 1
                    if error and len(batch_errors) < 10:
                        batch_errors.append(error)
            batch_metrics.append(
                {
                    "attempted": batch_attempted,
                    "succeeded": batch_succeeded,
                    "failed": batch_failed,
                    "request_charge": batch_request_charge,
                    "errors": batch_errors,
                }
            )

    metrics = {
        "batch_count": len(batch_metrics),
        "attempted": sum(item["attempted"] for item in batch_metrics),
        "succeeded": sum(item["succeeded"] for item in batch_metrics),
        "failed": sum(item["failed"] for item in batch_metrics),
        "request_charge": sum(item["request_charge"] for item in batch_metrics),
        "errors": [
            error
            for item in batch_metrics
            for error in item["errors"]
        ][:10],
        "max_source_watermark": max_source_watermark,
        "duration_ms": int((time.perf_counter() - started) * 1000),
    }
    return metrics


def commit_watermark(
    spark_session: Any,
    *,
    table_name: str,
    pipeline_name: str,
    previous_value: datetime,
    new_value: datetime,
    run_id: str,
) -> None:
    """Append the new checkpoint using the same safety checks as the app."""
    if new_value < previous_value:
        raise ValueError("A watermark cannot move backwards")

    latest = read_latest_watermark(
        spark_session,
        table_name=table_name,
        pipeline_name=pipeline_name,
    )
    if latest != previous_value:
        raise RuntimeError(
            "Watermark changed during the run. Refusing to overwrite a newer checkpoint."
        )

    spark_session.sql(
        """
        INSERT INTO IDENTIFIER(:table_name)
        (pipeline_name, watermark_value, created_on, run_id, previous_watermark_value)
        VALUES (:pipeline_name, :watermark_value, current_timestamp(), :run_id, :previous_value)
        """,
        args={
            "table_name": table_name,
            "pipeline_name": pipeline_name,
            "watermark_value": new_value,
            "run_id": run_id,
            "previous_value": previous_value,
        },
    )


run_id = str(uuid4())
metrics = asyncio.run(
    upload_from_driver(
        documents.toLocalIterator(prefetchPartitions=False),
        credential=dbutils.credentials.getServiceCredentialsProvider(
            values["cosmos_service_credential_name"]
        ),
        endpoint=values["cosmos_endpoint"],
        database_name=values["cosmos_database"],
        container_name=values["cosmos_container"],
        batch_size=positive_int(values, "poc_batch_size", 500),
        max_concurrency=positive_int(values, "poc_max_concurrency", 16),
    )
)

LOGGER.info("Final POC metrics: %s", metrics)
if metrics["failed"]:
    raise RuntimeError(
        f"POC upload failed for {metrics['failed']} of {metrics['attempted']} documents"
    )

if metrics["attempted"] and metrics["max_source_watermark"] is not None:
    commit_watermark(
        spark,
        table_name=watermark_table,
        pipeline_name=values["pipeline_name"],
        previous_value=latest_watermark,
        new_value=metrics["max_source_watermark"],
        run_id=run_id,
    )
    LOGGER.info(
        "Hourly watermark committed run_id=%s value=%s",
        run_id,
        metrics["max_source_watermark"],
    )
else:
    LOGGER.info("No documents were uploaded; the watermark was not advanced")
