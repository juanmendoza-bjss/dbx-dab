from __future__ import annotations

import logging
from dataclasses import replace
from datetime import datetime, timezone
from typing import TYPE_CHECKING
from uuid import uuid4

from insurance_etl.audit.failure_store import UnityCatalogUploadFailureStore
from insurance_etl.audit.sanitization import UnityCatalogSanitizationStore
from insurance_etl.audit.store import UnityCatalogUploadAuditStore
from insurance_etl.config.settings import RuntimeSettings
from insurance_etl.cosmos.writer import CosmosWriter
from insurance_etl.extraction.incremental import IncrementalExtractor
from insurance_etl.mapping.cosmos_document import build_cosmos_documents
from insurance_etl.shared.models import CosmosWriteError, UploadMetrics
from insurance_etl.watermark.store import UnityCatalogWatermarkStore

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

LOGGER = logging.getLogger(__name__)

FAILURE_THRESHOLD_PERCENT = 2


def _record_failure_audit(
    audit_store: UnityCatalogUploadAuditStore,
    *,
    run_id: str,
    pipeline_name: str,
    source_watermark: datetime | None,
    metrics: UploadMetrics,
    status: str = "FAILED",
) -> None:
    """Best-effort failure reporting that never replaces the original exception."""
    try:
        audit_store.record(
            run_id=run_id,
            pipeline_name=pipeline_name,
            lane="lane1",
            status=status,
            source_watermark=source_watermark,
            metrics=metrics,
        )
    except Exception:
        LOGGER.exception("Failed to write failure audit run_id=%s", run_id)


def _exceeds_failure_threshold(metrics: UploadMetrics) -> bool:
    return (
        metrics.attempted > 0
        and metrics.failed * 100 > metrics.attempted * FAILURE_THRESHOLD_PERCENT
    )


def _with_failure_reference(
    metrics: UploadMetrics,
    *,
    table_name: str,
    run_id: str,
) -> UploadMetrics:
    reference = f"Individual failures: table={table_name}; run_id={run_id}"
    return replace(metrics, error_message=reference)


def _record_failures(
    failure_store: UnityCatalogUploadFailureStore,
    metrics: UploadMetrics,
) -> None:
    failure_store.record_many(failures=metrics.failures)


def run_lane1(spark: SparkSession, settings: RuntimeSettings) -> UploadMetrics:
    """Execute Lane 1 and apply the configured document-failure threshold."""
    run_id = str(uuid4())
    stage = "initialise"
    current_watermark = None
    latest_watermark = None
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    dataset_version = datetime.now(timezone.utc)
    watermark_store = UnityCatalogWatermarkStore(
        spark,
        settings.control.watermark_fqn,
        settings.pipeline_name,
    )
    audit_store = UnityCatalogUploadAuditStore(spark, settings.control.upload_audit_fqn)
    failure_store = UnityCatalogUploadFailureStore(spark, settings.control.upload_failure_fqn)
    sanitization_store = UnityCatalogSanitizationStore(
        spark,
        settings.control.sanitization_fqn,
    )
    try:
        stage = "read_watermark"
        latest_watermark = watermark_store.read_latest()
        current_watermark = watermark_store.read_ingestion_start()
        LOGGER.info(
            "Starting Lane 1 run_id=%s latest_watermark=%s ingestion_start=%s",
            run_id,
            latest_watermark,
            current_watermark,
        )

        stage = "extract"
        LOGGER.info(
            "Starting Incremental Extraction process for job run_id=%s watermark=%s\n",
            run_id,
            current_watermark,
        )
        candidates = IncrementalExtractor(spark, settings.source).extract(current_watermark)

        stage = "map_documents"
        LOGGER.info(
            "Starting CosmosDB Document mapping process for run_id=%s watermark=%s\n",
            run_id,
            current_watermark,
        )
        cosmos_documents, sanitization_documents = build_cosmos_documents(
            candidates,
            dataset_version=dataset_version,
        )

        stage = "record_sanitization"
        sanitization_summary = sanitization_store.record_documents(
            sanitization_documents,
            run_id=run_id,
        )
        LOGGER.info(
            "Sanitization report recorded "
            "run_id=%s records=%s vrm_sanitized_count=%s "
            "policy_nbr_sanitized_count=%s",
            run_id,
            sanitization_summary["records"],
            sanitization_summary["vrm_sanitized_count"],
            sanitization_summary["policy_nbr_sanitized_count"],
        )

        stage = "write_cosmos"
        LOGGER.info(
            "Starting CosmosDB Document writting process for run_id=%s watermark=%s\n",
            run_id,
            current_watermark,
        )
        metrics = CosmosWriter(settings.cosmos).write(
            cosmos_documents,
            run_id=run_id,
        )
        if metrics.attempted and metrics.max_source_watermark is not None:
            stage = "commit_watermark"
            watermark_store.commit(
                previous_value=current_watermark,
                new_value=metrics.max_source_watermark,
                run_id=run_id,
                expected_latest_value=latest_watermark,
            )
        status = "SUCCEEDED" if metrics.attempted else "NO_DATA"
        audit_store.record(
            run_id=run_id,
            pipeline_name=settings.pipeline_name,
            lane="lane1",
            status=status,
            source_watermark=current_watermark,
            metrics=metrics,
        )
        # LOGGER.info("Lane 1 completed run_id=%s metrics=%s", run_id, metrics)
        LOGGER.info(
            "Historical Ingestion job completed "
            "run_id=%s attempted=%s succeeded=%s failed=%s "
            "request_charge=%.2f duration_ms=%s "
            "max_source_watermark=%s failure_count=%s",
            run_id,
            metrics.attempted,
            metrics.succeeded,
            metrics.failed,
            metrics.request_charge,
            metrics.duration_ms,
            metrics.max_source_watermark,
            len(metrics.failures),
        )
        return metrics
    except CosmosWriteError as exc:
        LOGGER.warning("Lane 1 recorded failed transactions run_id=%s stage=%s", run_id, stage)
        _record_failures(failure_store, exc.metrics)
        failure_metrics = _with_failure_reference(
            exc.metrics,
            table_name=settings.control.upload_failure_fqn,
            run_id=run_id,
        )
        if not _exceeds_failure_threshold(exc.metrics):
            if exc.metrics.attempted and exc.metrics.max_source_watermark is not None:
                stage = "commit_watermark"
                watermark_store.commit(
                    previous_value=current_watermark,
                    new_value=exc.metrics.max_source_watermark,
                    run_id=run_id,
                    expected_latest_value=latest_watermark,
                )
            audit_store.record(
                run_id=run_id,
                pipeline_name=settings.pipeline_name,
                lane="lane1",
                status=(
                    "SUCCEEDED_WITH_FAILURES"
                    if exc.metrics.attempted
                    else "NO_DATA"
                ),
                source_watermark=current_watermark,
                metrics=failure_metrics,
            )
            # LOGGER.info(
            #     "Lane 1 completed with acceptable failures run_id=%s metrics=%s",
            #     run_id,
            #     exc.metrics,
            # )
            LOGGER.info(
                "Historical Ingestion job completed with acceptable failures "
                "run_id=%s attempted=%s succeeded=%s failed=%s "
                "request_charge=%.2f duration_ms=%s "
                "max_source_watermark=%s failure_count=%s",
                run_id,
                exc.metrics.attempted,
                exc.metrics.succeeded,
                exc.metrics.failed,
                exc.metrics.request_charge,
                exc.metrics.duration_ms,
                exc.metrics.max_source_watermark,
                len(exc.metrics.failures),
            )
            return exc.metrics
        _record_failure_audit(
            audit_store,
            run_id=run_id,
            pipeline_name=settings.pipeline_name,
            source_watermark=current_watermark,
            metrics=failure_metrics,
            status="FAILED_PENDING_RECOVERY",
        )
        raise CosmosWriteError(
            f"Cosmos upload failed above {FAILURE_THRESHOLD_PERCENT}% threshold: "
            f"{exc.metrics.failed} of {exc.metrics.attempted} documents",
            failure_metrics,
        ) from exc
    except Exception as exc:
        error_message = f"stage={stage}; {type(exc).__name__}: {exc}"
        LOGGER.exception("Lane 1 failed run_id=%s stage=%s", run_id, stage)
        _record_failure_audit(
            audit_store,
            run_id=run_id,
            pipeline_name=settings.pipeline_name,
            source_watermark=current_watermark,
            metrics=UploadMetrics(error_message=error_message),
        )
        raise
