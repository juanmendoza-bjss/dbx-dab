# Databricks notebook source
"""POC: driver-side asynchronous Cosmos publisher."""

import asyncio
import json
import logging
import time
from datetime import datetime, timezone
from typing import Any

from uuid import uuid4

from insurance_etl.audit.store import UnityCatalogUploadAuditStore
from insurance_etl.config.settings import RuntimeSettings
from insurance_etl.extraction.incremental import IncrementalExtractor
from insurance_etl.mapping.cosmos_document import build_cosmos_documents
from insurance_etl.notebook import read_widgets
from insurance_etl.shared.models import UploadMetrics
from insurance_etl.watermark.store import UnityCatalogWatermarkStore

logging.basicConfig(level=logging.INFO)
logging.getLogger(
    "azure.cosmos._cosmos_http_logging_policy"
).setLevel(logging.WARNING)

logging.getLogger(
    "azure.core.pipeline.policies.http_logging_policy"
).setLevel(logging.WARNING)
LOGGER = logging.getLogger("cosmos_option_a_poc")

# COMMAND ----------
# Runtime parameters. The Delta Ingestion SQL query is loaded from the installed wheel.
WIDGETS = (
    "pipeline_name", "source_catalog", "source_schema", "combined_source_schema",
    "personal_vehicle_table", "fleet_vehicle_table", "policy_table",
    "clu_category_table", "class_of_use_table", "policy_holder_table",
    "personal_named_driver_table", "fleet_named_driver_table",
    "customer_organisation_table", "customer_org_relation_table",
    "nav_insurer_family_table", "control_catalog", "control_schema",
    "watermark_table", "upload_audit_table", "cosmos_endpoint",
    "cosmos_database", "cosmos_container", "cosmos_service_credential_name",
    "poc_batch_size", "poc_max_concurrency",
)

values = read_widgets(dbutils, WIDGETS)


def _positive_int(name: str, default: int) -> int:
    raw = values.get(name, "").strip()
    return int(raw) if raw else default


settings = RuntimeSettings.from_mapping(
    values,
    # This provider remains on the notebook driver. It must not be placed in
    # a Spark closure or passed to mapInPandas.
    cosmos_credential=dbutils.credentials.getServiceCredentialsProvider(
        values["cosmos_service_credential_name"]
    ),
)

# COMMAND ----------
# Read the latest successful watermark from the existing Unity Catalog store.
watermark_store = UnityCatalogWatermarkStore(
    spark,
    settings.control.watermark_fqn,
    settings.pipeline_name,
)
audit_store = UnityCatalogUploadAuditStore(
    spark,
    settings.control.upload_audit_fqn,
)
latest_watermark = watermark_store.read()
LOGGER.info("Latest successful watermark: %s", latest_watermark)
if latest_watermark is None:
    raise RuntimeError(
        "Hourly POC cannot run because the watermark store has no prior "
        "successful watermark."
    )

# COMMAND ----------
# Use the wheel's packaged Delta Ingestion SQL and standard extractor.
candidates = IncrementalExtractor(spark, settings.source).extract(latest_watermark)
LOGGER.info("Candidate schema: %s", candidates.schema.simpleString())

# COMMAND ----------
# Reuse the existing Cosmos document contract.
dataset_version = datetime.now(timezone.utc)
documents = build_cosmos_documents(candidates, dataset_version=dataset_version)

# COMMAND ----------
async def _upsert_documents(
    document_iterator: Any,
    *,
    credential: Any,
    endpoint: str,
    database_name: str,
    container_name: str,
    batch_size: int,
    max_concurrency: int,
) -> dict[str, Any]:
    """Upload documents from the driver using one async Cosmos client."""
    from azure.cosmos.aio import CosmosClient

    semaphore = asyncio.Semaphore(max_concurrency)
    batch_metrics: list[dict[str, Any]] = []
    max_source_watermark: datetime | None = None
    started = time.perf_counter()
    batch: list[dict[str, Any]] = []

    async def upload_one(container: Any, document: dict[str, Any]):
        charge = 0.0

        def response_hook(headers: dict[str, str], _result: object) -> None:
            nonlocal charge
            charge = float(headers.get("x-ms-request-charge", 0.0))

        try:
            async with semaphore:
                await container.upsert_item(
                    document,
                    response_hook=response_hook,
                )
            return True, charge, None
        except Exception as exc:  # POC: retain representative failures.
            return False, charge, f"{type(exc).__name__}: {exc}"

    async def flush(container: Any, pending: list[dict[str, Any]]) -> dict[str, Any]:
        results = await asyncio.gather(*(upload_one(container, item) for item in pending))
        batch_succeeded = 0
        batch_failed = 0
        batch_request_charge = 0.0
        batch_errors: list[str] = []
        for success, charge, error in results:
            batch_request_charge += charge
            if success:
                batch_succeeded += 1
            else:
                batch_failed += 1
                if error and len(batch_errors) < 10:
                    batch_errors.append(error)
        return {
            "attempted": len(results),
            "succeeded": batch_succeeded,
            "failed": batch_failed,
            "request_charge": batch_request_charge,
            "errors": batch_errors,
        }

    async with CosmosClient(endpoint, credential=credential) as client:
        container = client.get_database_client(database_name).get_container_client(
            container_name
        )
        for row in document_iterator:
            batch.append(
                {
                    "document": json.loads(row["document_json"]),
                    "source_watermark": row["source_watermark"],
                }
            )
            if len(batch) >= batch_size:
                batch_metrics.append(
                    await flush(container, [item["document"] for item in batch])
                )
                for item in batch:
                    candidate_watermark = item["source_watermark"]
                    if candidate_watermark is not None and (
                        max_source_watermark is None
                        or candidate_watermark > max_source_watermark
                    ):
                        max_source_watermark = candidate_watermark
                batch.clear()
        if batch:
            batch_metrics.append(
                await flush(container, [item["document"] for item in batch])
            )
            for item in batch:
                candidate_watermark = item["source_watermark"]
                if candidate_watermark is not None and (
                    max_source_watermark is None
                    or candidate_watermark > max_source_watermark
                ):
                    max_source_watermark = candidate_watermark

    return {
        "batch_count": len(batch_metrics),
        "attempted": sum(item["attempted"] for item in batch_metrics),
        "succeeded": sum(item["succeeded"] for item in batch_metrics),
        "failed": sum(item["failed"] for item in batch_metrics),
        "request_charge": sum(item["request_charge"] for item in batch_metrics),
        "duration_ms": int((time.perf_counter() - started) * 1000),
        "errors": [
            error for item in batch_metrics for error in item["errors"]
        ][:10],
        "max_source_watermark": max_source_watermark,
    }

# COMMAND ----------
# Stream rows to the driver instead of collecting the complete DataFrame.
run_id = str(uuid4())
try:
    metrics = await _upsert_documents(
        documents.toLocalIterator(prefetchPartitions=False),
        credential=settings.cosmos.credential,
        endpoint=settings.cosmos.endpoint,
        database_name=settings.cosmos.database,
        container_name=settings.cosmos.container,
        batch_size=_positive_int("poc_batch_size", 500),
        max_concurrency=_positive_int("poc_max_concurrency", 16),
    )
except Exception as exc:
    failure_metrics = UploadMetrics(
        error_message=f"{type(exc).__name__}: {exc}",
    )
    audit_store.record(
        run_id=run_id,
        pipeline_name=settings.pipeline_name,
        lane="hourly ingestion poc",
        status="FAILED",
        source_watermark=latest_watermark,
        metrics=failure_metrics,
    )
    raise

LOGGER.info("POC upload metrics: %s", metrics)
upload_metrics = UploadMetrics(
    attempted=metrics["attempted"],
    succeeded=metrics["succeeded"],
    failed=metrics["failed"],
    request_charge=metrics["request_charge"],
    duration_ms=metrics["duration_ms"],
    max_source_watermark=metrics["max_source_watermark"],
    error_message=" | ".join(metrics["errors"]) or None,
)
if metrics["failed"]:
    audit_store.record(
        run_id=run_id,
        pipeline_name=settings.pipeline_name,
        lane="hourly ingestion poc",
        status="FAILED",
        source_watermark=latest_watermark,
        metrics=upload_metrics,
    )
    raise RuntimeError(
        f"POC upload failed for {metrics['failed']} of {metrics['attempted']} documents"
    )

if metrics["attempted"] and metrics["max_source_watermark"] is not None:
    watermark_store.commit(
        previous_value=latest_watermark,
        new_value=metrics["max_source_watermark"],
        run_id=run_id,
    )
    audit_status = "SUCCEEDED"
    LOGGER.info(
        "Hourly watermark committed run_id=%s value=%s",
        run_id,
        metrics["max_source_watermark"],
    )
else:
    audit_status = "NO_DATA"
    LOGGER.info("No documents were uploaded; the watermark was not advanced")

audit_store.record(
    run_id=run_id,
    pipeline_name=settings.pipeline_name,
    lane="hourly ingestion poc",
    status=audit_status,
    source_watermark=latest_watermark,
    metrics=upload_metrics,
)
