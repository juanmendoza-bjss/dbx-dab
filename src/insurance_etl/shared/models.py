from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime


@dataclass(frozen=True)
class UploadMetrics:
    attempted: int = 0
    succeeded: int = 0
    failed: int = 0
    request_charge: float = 0.0
    duration_ms: int = 0
    max_source_watermark: datetime | None = None
    error_message: str | None = None
    failures: tuple[CosmosUploadFailure, ...] = ()


@dataclass(frozen=True)
class CosmosUploadFailure:
    """One document-level Cosmos upload failure."""

    run_id: str
    document_id: str
    vrm: str | None
    document_json: str
    error_message: str
    status: str
    created_on: datetime


class CosmosWriteError(RuntimeError):
    def __init__(self, message: str, metrics: UploadMetrics) -> None:
        super().__init__(message)
        self.metrics = metrics
