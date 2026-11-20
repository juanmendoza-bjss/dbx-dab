from __future__ import annotations

import asyncio
import json
import time
from collections.abc import Iterable
from dataclasses import asdict
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any
from azure.cosmos.exceptions import CosmosHttpResponseError

from insurance_etl.config.settings import CosmosSettings
from insurance_etl.shared.models import CosmosUploadFailure, CosmosWriteError, UploadMetrics

if TYPE_CHECKING:
    from pyspark.sql import DataFrame


def _chunks(items: list[dict[str, Any]], size: int) -> Iterable[list[dict[str, Any]]]:
    for index in range(0, len(items), size):
        yield items[index : index + size]


def _decode_documents(values: Iterable[str]) -> list[dict[str, Any]]:
    documents: list[dict[str, Any]] = []
    for value in values:
        try:
            documents.append(json.loads(value))
        except Exception as exc:
            raise ValueError(
                f"Unable to decode Cosmos document JSON: {type(exc).__name__}: {exc}"
            ) from exc
    return documents


def _create_cosmos_client(settings: CosmosSettings) -> Any:
    from azure.cosmos.aio import CosmosClient

    return CosmosClient(
        settings.endpoint,
        credential=settings.credential,
        retry_total=settings.retry_total,
    )


async def _upsert_document(
    container: Any,
    semaphore: asyncio.Semaphore,
    document: dict[str, Any],
    *,
    run_id: str,
) -> tuple[bool, float, CosmosUploadFailure | None]:
    charge = 0.0
    document_json = json.dumps(document, ensure_ascii=False, separators=(",", ":"))

    def failure_record(error_message: str) -> CosmosUploadFailure:
        return CosmosUploadFailure(
            run_id=run_id,
            document_id=str(document["id"]),
            vrm=document.get("vrm"),
            document_json=document_json,
            error_message=error_message,
            status="PENDING",
            created_on=datetime.now(timezone.utc),
        )

    def response_hook(headers: dict[str, str], _result: object) -> None:
        nonlocal charge
        charge = float(headers.get("x-ms-request-charge", 0.0))

    try:
        async with semaphore:
            await container.upsert_item(document, response_hook=response_hook)
        return True, charge, None
    except CosmosHttpResponseError as exc:
        message = getattr(exc, "message", None)
        if message is None:
            try:
                message = str(exc)
            except Exception:
                message = f"{type(exc).__name__}"
        return False, charge, failure_record(
            (
                f"CosmosHttpResponseError: "
                f"status={getattr(exc, 'status_code', None)}; "
                f"substatus={getattr(exc, 'sub_status', None)}; "
                f"activity_id={getattr(exc, 'activity_id', None)}; "
                f"message={message}"
            )
        )
    except Exception as exc:
        # Keep failures document-scoped so the driver receives aggregate metrics.
        return False, charge, failure_record(f"{type(exc).__name__}: {exc}")


async def _upload_partition(
    batches: Iterable[Any],
    settings: CosmosSettings,
    *,
    run_id: str = "unknown",
) -> list[dict[str, Any]]:
    import pandas as pd

    batch_metrics: list[dict[str, Any]] = []
    semaphore = asyncio.Semaphore(settings.max_concurrency)

    async with _create_cosmos_client(settings) as client:
        container = client.get_database_client(settings.database).get_container_client(
            settings.container
        )

        buffer_size = max(settings.operation_buffer, settings.max_concurrency)
        for batch in batches:
            started = time.perf_counter()
            documents = _decode_documents(batch["document_json"].tolist())
            succeeded = 0
            failed = 0
            request_charge = 0.0
            failures: list[CosmosUploadFailure] = []
            for buffered_documents in _chunks(documents, buffer_size):
                results = await asyncio.gather(
                    *(
                        _upsert_document(
                            container,
                            semaphore,
                            document,
                            run_id=run_id,
                        )
                        for document in buffered_documents
                    )
                )
                for success, charge, error in results:
                    request_charge += charge
                    if success:
                        succeeded += 1
                    else:
                        failed += 1
                        if error is not None:
                            failures.append(error)
            max_source_watermark = batch["source_watermark"].max()
            batch_metrics.append(
                {
                    "attempted": len(documents),
                    "succeeded": succeeded,
                    "failed": failed,
                    "request_charge": request_charge,
                    "duration_ms": int((time.perf_counter() - started) * 1000),
                    "max_source_watermark": (
                        None
                        if pd.isna(max_source_watermark)
                        else max_source_watermark.to_pydatetime()
                    ),
                    # error_message is an existing mapInPandas transport field.
                    # It carries every document failure to the driver; lane1
                    # replaces it with a table pointer before audit persistence.
                    "error_message": (
                        json.dumps(
                            [
                                {
                                    **asdict(failure),
                                    "created_on": failure.created_on.isoformat(),
                                }
                                for failure in failures
                            ],
                            ensure_ascii=False,
                        )
                        if failures
                        else None
                    ),
                }
            )

    return batch_metrics


def _partition_uploader(settings: CosmosSettings, run_id: str = "unknown"):
    def upload(iterator):
        import pandas as pd

        for metrics in asyncio.run(_upload_partition(iterator, settings, run_id=run_id)):
            yield pd.DataFrame([metrics])

    return upload


class CosmosWriter:
    """Distributed, bounded-concurrency Cosmos writer compatible with serverless Spark."""

    METRIC_SCHEMA = """
        attempted long,
        succeeded long,
        failed long,
        request_charge double,
        duration_ms long,
        max_source_watermark timestamp,
        error_message string
    """

    def __init__(self, settings: CosmosSettings) -> None:
        self._settings = settings

    def write(self, documents: DataFrame, *, run_id: str = "unknown") -> UploadMetrics:
        from pyspark.sql import functions as F

        upload_started = time.perf_counter()
        rows = (
            documents.repartition(self._settings.write_partitions)
            .mapInPandas(
                _partition_uploader(self._settings, run_id),
                schema=self.METRIC_SCHEMA,
            )
            .agg(
                F.coalesce(F.sum("attempted"), F.lit(0)).alias("attempted"),
                F.coalesce(F.sum("succeeded"), F.lit(0)).alias("succeeded"),
                F.coalesce(F.sum("failed"), F.lit(0)).alias("failed"),
                F.coalesce(F.sum("request_charge"), F.lit(0.0)).alias("request_charge"),
                F.coalesce(F.max("duration_ms"), F.lit(0)).alias("duration_ms"),
                F.max("max_source_watermark").alias("max_source_watermark"),
                F.collect_list("error_message").alias("failure_payloads"),
            )
            .collect()
        )
        row = rows[0]
        row_values = row.asDict() if hasattr(row, "asDict") else row
        failure_records: list[CosmosUploadFailure] = []
        for records_json in row_values.get("failure_payloads", []) or []:
            if not records_json:
                continue
            for record in json.loads(records_json):
                record["created_on"] = datetime.fromisoformat(record["created_on"])
                failure_records.append(CosmosUploadFailure(**record))

        metrics = UploadMetrics(
            attempted=row["attempted"],
            succeeded=row["succeeded"],
            failed=row["failed"],
            request_charge=row["request_charge"],
            duration_ms=int((time.perf_counter() - upload_started) * 1000),
            max_source_watermark=row["max_source_watermark"],
            error_message=(
                "document-level failures captured"
                if failure_records
                else None
            ),
            failures=tuple(failure_records),
        )
        if metrics.failed:
            raise CosmosWriteError(
                f"Cosmos upload failed for {metrics.failed} of {metrics.attempted} documents",
                metrics,
            )
        return metrics
