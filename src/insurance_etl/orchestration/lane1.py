from __future__ import annotations

import logging
from dataclasses import replace
from datetime import datetime, timezone
from typing import TYPE_CHECKING
from uuid import uuid4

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
import json

def _record_failure_audit(
    audit_store: UnityCatalogUploadAuditStore,
    *,
    run_id: str,
    pipeline_name: str,
    source_watermark: datetime | None,
    metrics: UploadMetrics,
) -> None:
    """Best-effort failure reporting that never replaces the original exception."""
    try:
        audit_store.record(
            run_id=run_id,
            pipeline_name=pipeline_name,
            lane="lane1",
            status="FAILED",
            source_watermark=source_watermark,
            metrics=metrics,
        )
    except Exception:
        LOGGER.exception("Failed to write failure audit run_id=%s", run_id)

def log_dataframe_diagnostic(
    dataframe,
    *,
    name: str,
    run_id: str,
    sample_size: int = 2,
) -> None:
    schema = [
        {
            "name": field.name,
            "type": field.dataType.simpleString(),
            "nullable": field.nullable,
        }
        for field in dataframe.schema.fields
    ]

    LOGGER.info(
        "DataFrame schema name=%s run_id=%s schema=%s",
        name,
        run_id,
        json.dumps(schema),
    )

    try:
        sample_rows = [
            row.asDict(recursive=True)
            for row in dataframe.limit(sample_size).collect()
        ]

        LOGGER.info(
            "DataFrame sample name=%s run_id=%s rows=%s",
            name,
            run_id,
            json.dumps(sample_rows, default=str),
        )
    except Exception as exc:
        raise RuntimeError(
            f"DataFrame sample failed name={name}; "
            f"schema={json.dumps(schema)}; "
            f"{type(exc).__name__}: {exc}"
        ) from exc

    try:
        row_count = dataframe.count()

        LOGGER.info(
            f"DataFrame count name={name} "
            f"run_id={run_id} count={row_count}"
        )
    except Exception as exc:
        raise RuntimeError(
            f"DataFrame full count failed name={name}; "
            f"schema={json.dumps(schema)}; "
            f"{type(exc).__name__}: {exc}"
        ) from exc


def run_lane1(spark: SparkSession, settings: RuntimeSettings) -> UploadMetrics:
    """Execute Lane 1 and commit its watermark only after all Cosmos writes succeed."""
    run_id = str(uuid4())
    stage = "initialise"
    current_watermark = None
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    dataset_version = datetime.now(timezone.utc)
    watermark_store = UnityCatalogWatermarkStore(
        spark,
        settings.control.watermark_fqn,
        settings.pipeline_name,
    )
    audit_store = UnityCatalogUploadAuditStore(spark, settings.control.upload_audit_fqn)
    try:
        stage = "read_watermark"
        current_watermark = watermark_store.read()
        LOGGER.info(
            "Starting Lane 1 run_id=%s watermark=%s",
            run_id,
            current_watermark,
        )

        stage = "extract"
        candidates = IncrementalExtractor(spark, settings.source).extract(current_watermark)

        log_dataframe_diagnostic(
            candidates,
            name="candidates",
            run_id=run_id,
            sample_size=2,
        )

        stage = "map_documents"
        documents = build_cosmos_documents(candidates, dataset_version=dataset_version)

        log_dataframe_diagnostic(
            documents,
            name="documents",
            run_id=run_id,
            sample_size=2,
        )

        stage = "write_cosmos"
        metrics = CosmosWriter(settings.cosmos).write(documents)
        if metrics.attempted and metrics.max_source_watermark is not None:
            stage = "commit_watermark"
            watermark_store.commit(
                previous_value=current_watermark,
                new_value=metrics.max_source_watermark,
                run_id=run_id,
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
        LOGGER.info("Lane 1 completed run_id=%s metrics=%s", run_id, metrics)
        return metrics
    except CosmosWriteError as exc:
        LOGGER.exception("Lane 1 failed run_id=%s stage=%s", run_id, stage)
        _record_failure_audit(
            audit_store,
            run_id=run_id,
            pipeline_name=settings.pipeline_name,
            source_watermark=current_watermark,
            metrics=replace(
                exc.metrics,
                error_message=f"stage={stage}; {exc.metrics.error_message or str(exc)}",
            ),
        )
        raise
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
