# Databricks notebook source
"""POC: driver-side asynchronous Cosmos publisher."""

import asyncio
import json
import logging
import time
from datetime import datetime, timezone
from typing import Any

from uuid import uuid4
from azure.cosmos.exceptions import CosmosHttpResponseError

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
stage = "initialise"


def _record_failure_audit(
    audit_store: UnityCatalogUploadAuditStore,
    *,
    run_id: str,
    pipeline_name: str,
    source_watermark: datetime | None,
    metrics: UploadMetrics,
) -> None:
    """Record failure details without replacing the original exception."""
    try:
        audit_store.record(
            run_id=run_id,
            pipeline_name=pipeline_name,
            lane="hourly ingestion poc",
            status="FAILED",
            source_watermark=source_watermark,
            metrics=metrics,
        )
    except Exception:
        LOGGER.exception("Failed to write failure audit run_id=%s", run_id)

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
    "cosmos_database", "cosmos_container", "dbx_service_credential_name",
    "cosmos_retry_total", "hourly_delta_batch_size", "hourly_delta_max_concurrency",
)

values = read_widgets(dbutils, WIDGETS)


def _positive_int(name: str, default: int) -> int:
    raw = values.get(name, "").strip()
    return int(raw) if raw else default


stage = "configure_runtime"
try:
    # This provider remains on the notebook driver. It must not be placed in
    # a Spark closure.
    cosmos_credential = dbutils.credentials.getServiceCredentialsProvider(
        values["dbx_service_credential_name"]
    )
except Exception as exc:
    LOGGER.exception(
        "Failed to obtain Cosmos service credential stage=%s credential_name=%s",
        stage,
        values.get("dbx_service_credential_name", "<missing>"),
    )
    raise RuntimeError(
        "Cosmos service credential acquisition failed "
        f"for credential '{values.get('dbx_service_credential_name', '<missing>')}'"
    ) from exc

try:
    settings = RuntimeSettings.from_mapping(
        values,
        cosmos_credential=cosmos_credential,
    )
except Exception as exc:
    LOGGER.exception("Failed to build runtime settings stage=%s", stage)
    raise RuntimeError("Runtime configuration failed") from exc

# COMMAND ----------
# Read the latest successful watermark from the existing Unity Catalog store.
stage = "read_watermark"
watermark_store = UnityCatalogWatermarkStore(
    spark,
    settings.control.watermark_fqn,
    settings.pipeline_name,
)
audit_store = UnityCatalogUploadAuditStore(
    spark,
    settings.control.upload_audit_fqn,
)
latest_watermark = watermark_store.read_latest()
ingestion_start_watermark = watermark_store.read_ingestion_start()
LOGGER.info(
    "Latest successful watermark: %s; ingestion start watermark: %s",
    latest_watermark,
    ingestion_start_watermark,
)
if ingestion_start_watermark is None:
    raise RuntimeError(
        "Hourly POC cannot run because the watermark store has no prior "
        "successful watermark."
    )

# COMMAND ----------
# Use the wheel's packaged Delta Ingestion SQL and standard extractor.
stage = "extract"
candidates = IncrementalExtractor(spark, settings.source).extract(
    ingestion_start_watermark
)
LOGGER.info("Candidate schema: %s", candidates.schema.simpleString())

# COMMAND ----------
# Reuse the existing Cosmos document contract.
stage = "map_documents"
dataset_version = datetime.now(timezone.utc)
documents = build_cosmos_documents(candidates, dataset_version=dataset_version)

# COMMAND ----------
async def _upsert_documents(
    document_iterator: Any,
    *,
    cosmos_settings: Any,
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
        except CosmosHttpResponseError as exc:
            return False, charge, (
                f"CosmosHttpResponseError: "
                f"status={getattr(exc, 'status_code', None)}; "
                f"substatus={getattr(exc, 'sub_status', None)}; "
                f"activity_id={getattr(exc, 'activity_id', None)}; "
                f"message={getattr(exc, 'message', str(exc))}"
            )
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

    async with CosmosClient(
        cosmos_settings.endpoint,
        credential=cosmos_settings.credential,
        retry_total=cosmos_settings.retry_total,
    ) as client:
        container = client.get_database_client(cosmos_settings.database).get_container_client(
            cosmos_settings.container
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
stage = "upload_cosmos"
try:
    metrics = await _upsert_documents(
        documents.toLocalIterator(prefetchPartitions=False),
        cosmos_settings=settings.cosmos,
        batch_size=_positive_int("hourly_delta_batch_size", 500),
        max_concurrency=_positive_int("hoiurly_delta_max_concurrency", 16),
    )
except Exception as exc:
    failure_metrics = UploadMetrics(
        error_message=f"stage={stage}; {type(exc).__name__}: {exc}",
    )
    _record_failure_audit(
        audit_store,
        run_id=run_id,
        pipeline_name=settings.pipeline_name,
        source_watermark=ingestion_start_watermark,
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
    error_message=(
        f"stage={stage}; "
        f"{' | '.join(metrics['errors'])}"
        if metrics["errors"]
        else None
    ),
)
if metrics["failed"]:
    _record_failure_audit(
        audit_store,
        run_id=run_id,
        pipeline_name=settings.pipeline_name,
        source_watermark=ingestion_start_watermark,
        metrics=upload_metrics,
    )
    raise RuntimeError(
        f"POC upload failed for {metrics['failed']} of {metrics['attempted']} documents"
    )

if metrics["attempted"] and metrics["max_source_watermark"] is not None:
    stage = "commit_watermark"
    try:
        watermark_store.commit(
            previous_value=ingestion_start_watermark,
            new_value=metrics["max_source_watermark"],
            run_id=run_id,
            expected_latest_value=latest_watermark,
        )
    except Exception as exc:
        watermark_failure_metrics = UploadMetrics(
            attempted=upload_metrics.attempted,
            succeeded=upload_metrics.succeeded,
            failed=upload_metrics.failed,
            request_charge=upload_metrics.request_charge,
            duration_ms=upload_metrics.duration_ms,
            max_source_watermark=upload_metrics.max_source_watermark,
            error_message=f"stage={stage}; {type(exc).__name__}: {exc}",
        )
        _record_failure_audit(
            audit_store,
            run_id=run_id,
            pipeline_name=settings.pipeline_name,
            source_watermark=ingestion_start_watermark,
            metrics=watermark_failure_metrics,
        )
        raise RuntimeError(
            f"Watermark commit failed for run_id={run_id}"
        ) from exc

    audit_status = "SUCCEEDED"
    LOGGER.info(
        "Hourly watermark committed run_id=%s value=%s",
        run_id,
        metrics["max_source_watermark"],
    )
else:
    audit_status = "NO_DATA"
    LOGGER.info("No documents were uploaded; the watermark was not advanced")

stage = "record_audit"
try:
    audit_store.record(
        run_id=run_id,
        pipeline_name=settings.pipeline_name,
        lane="hourly ingestion poc",
        status=audit_status,
        source_watermark=ingestion_start_watermark,
        metrics=upload_metrics,
    )
except Exception as exc:
    LOGGER.exception(
        "Failed to write final audit record run_id=%s stage=%s",
        run_id,
        stage,
    )
    raise RuntimeError(
        f"Final audit write failed for run_id={run_id}"
    ) from exc
