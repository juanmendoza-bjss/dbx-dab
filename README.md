# Insurance Data Publisher

A Databricks-native pipeline that publishes the latest valid motor-insurance record for each
VRM from the Silver layer to Cosmos DB for low-latency API access.

The solution will use two complementary processing lanes:

- **Primary incremental publish:** runs regularly, extracts records beyond the successful
  watermark, validates and maps them, performs idempotent Cosmos DB upserts, and advances the
  watermark only after success.
- **Recovery and reconciliation:** scans a wider historical window, detects missing or stale
  Cosmos DB documents, repairs differences, and reports unresolved issues.

Both lanes will share modular Python business logic, validation, document mapping, Cosmos DB
writing, logging, and metrics. Databricks Workflows will provide scheduling and orchestration, with thin notebook entry points and automated unit and integration tests.
