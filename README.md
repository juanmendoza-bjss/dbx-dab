# Insurance Data Publisher

A Databricks-native application that publishes the latest motor-insurance record for each VRM
from Unity Catalog to Cosmos DB for low-latency API access.

## What is implemented

- Lane 1 initial and incremental extraction using native Spark SQL parameter markers.
- Runtime catalog, schema, table, watermark, and environment configuration.
- External Unity Catalog Delta tables for watermark history and Cosmos upload metrics.
- Distributed Cosmos DB upserts through the async Azure SDK with bounded concurrency.
- Watermark advancement only after every upsert succeeds.
- Thin serverless notebooks that import an installable Python wheel.
- Databricks Asset Bundle definitions for development, test, and production.
- Shared foundations for Lane 2; reconciliation-specific logic remains future work.

The extraction SQL remains the current working query and intentionally contains no Python-side
data validation. Final validation rules are expected to be added to that SQL.

## Repository layout

```text
src/insurance_etl/   Reusable application package
notebooks/           Thin Databricks task entry points
resources/           Serverless jobs and environment targets
tests/               Local unit tests
docs/                Architecture, deployment, and operating notes
```

## Local checks

```bash
python -m pip install -r requirements.txt
ruff format --check .
ruff check .
python -m pytest
python -m build --wheel
```

## Databricks deployment

Replace every `REPLACE_ME_*` value under `resources/targets/`, configure Databricks CLI
authentication, and then run:

```bash
databricks bundle validate --target dev
databricks bundle deploy --target dev
databricks bundle run --target dev lane1_publish
```

Both schedules are deployed paused. See [docs/deployment.md](docs/deployment.md) before the first
run, especially for Unity Catalog permissions, external storage locations, secret setup, network
access, and Cosmos throughput tuning.
