# Insurance Data Publisher

Reusable Python whell package for an ADF-orchestrated Databricks publishing pipeline that
transfotrms latest valid insurance records into API-ready CosmosDB documents.

The package intentionally keeps notebooks thin. Business rules, validation, mapping,
watermark behaviour, audit summaries, and repository interfaces live in the wheel so they can
be tested before Databricks, CosmosDB, ADF, and Azure DevOps wiring is added.

## Current scope

- Buildable Python package skeleton.
- Typed domain models for source records and Cosmos documents.
- VRM normalisation.
- Validation and rejected-record modelling.
- Deterministic latest-valid-policy selection per VRM.
- Source-to-Cosmos document mapping.
- Publish service orchestration with repository protocols.
- Unit tests for pure bussiness logic and publish behaviour.

## Later integration points

- `DatabricksSourceRepository` for Spark SQL/View reads using a watermark.
- `CosmosPolicyRepository` for idempotent upserts.
- `WatermarkRepository` backed by a Delta/config table or agreed store.
- `AuditRepository` for run metrics and rejected records.

## Local commamds