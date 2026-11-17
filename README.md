# Insurance Data Publisher

The Insurance Data Publisher is a Databricks application that reads insurance data from Unity
Catalog and publishes the latest vehicle and policy information to Azure Cosmos DB. Cosmos DB
provides a low-latency source for downstream services that need to retrieve data by vehicle
registration mark (VRM).

## Goals

- Publish an initial population of insurance records to Cosmos DB.
- Keep Cosmos DB current with hourly changes from the source data.
- Advance the source watermark only after a batch has been uploaded successfully.
- Record upload results and failures in operational control tables.
- Deploy the application consistently across development, non-production, and production.

## How the application works

The Databricks workflow checks the watermark store and selects the appropriate ingestion path:

1. If no watermark exists, it runs the historical load for the initial publication.
2. If a valid watermark exists, it runs the hourly delta ingestion.
3. If a watermark row exists but its value is `NULL`, the workflow stops because the state is
   invalid.

The historical load uses distributed Spark processing for large volumes. The hourly process is a
driver-side asynchronous uploader intended for smaller recurring batches.

For the workflow design and task dependencies, see the
[workflow asset bundle guide](docs/workflow_asset_bundle_guide.md).

## Repository layout

```text
src/insurance_etl/       Reusable Python package and SQL resources
notebooks/               Databricks task notebooks
resources/               Databricks Asset Bundle job and target definitions
tests/                   Automated tests
docs/                    Design, deployment, and operating guidance
```

## Prerequisites

You need:

- Python 3.10–3.12 for local development.
- Access to the target Databricks workspace.
- Databricks CLI 1.12 or a compatible version.
- Unity Catalog access to the configured source and control tables.
- The required Cosmos DB identity, service credential, or secret configuration for the selected
  ingestion path.

Environment-specific values are configured in `resources/targets/targets.yml`. Replace placeholder
values before deploying.

## Local development

Install the development dependencies, run the checks, and build the wheel:

```bash
python -m pip install -r requirements.txt
ruff format --check .
ruff check .
python -m pytest
python -m build --wheel
```

The wheel contains the reusable `insurance_etl` package and its SQL files. Databricks notebooks
are kept thin and use the wheel for shared application logic.

### Updating the wheel version

The wheel version is defined in `pyproject.toml`:

```toml
[project]
version = "0.1.1"
```

Increment this version whenever the reusable package or its bundled SQL changes. Use a new
version for each deployable update, for example `0.1.2` for a backward-compatible change or
`0.2.0` for a larger behavior change.

After changing the version, rebuild the wheel and run the normal validation and deployment steps:

```bash
python -m build --wheel
databricks bundle validate --target dev
databricks bundle deploy --target dev
```

The Asset Bundle builds the wheel during deployment and installs the resulting artifact for the
Databricks tasks. Do not edit files in `dist/` directly; they are generated build outputs.

## Deploy to Databricks

Configure Databricks CLI authentication and update the target values first. Then validate and
deploy the bundle:

```bash
databricks bundle validate --target dev
databricks bundle deploy --target dev
```

The job schedule is paused by default. Start a manual development run with:

```bash
databricks bundle run --target dev serverless_lane1_publish
```

The workflow is configured to allow one active run and does not queue another run while the first
one is still running. Review the [workflow asset bundle guide](docs/workflow_asset_bundle_guide.md)
before the first deployment for permissions, control tables, authentication, and environment
configuration.

## Configuration and operational data

The bundle supplies source-table, control-table, Cosmos DB, concurrency, retry, and batch-size
settings to the notebooks. The control schema contains:

- A watermark table, which records the latest successfully processed source position.
- An upload-audit table, which records run status, counts, request charges, and errors.

Do not manually advance the watermark unless the operational procedure explicitly requires it.

## Contributing

1. Create a branch for the change.
2. Make the smallest change that addresses the requirement.
3. Run formatting, linting, tests, and the wheel build locally.
4. Update the relevant documentation when behavior or deployment configuration changes.
5. Open a pull request describing the change, validation performed, and any deployment impact.

Changes to ingestion logic should be tested with representative source data and should preserve
the rule that the watermark is committed only after a successful Cosmos upload.

## Further reading

- [Insurance ETL library guide](insurate-etl-libray-guide.md)
- [Historical load ingestion guide](docs/historical-load-ingestion-guide.md)
- [Hourly delta ingestion guide](docs/hourly-delta-ingestion-guide.md)
- [Workflow asset bundle guide](docs/workflow-asset-bundle-guide.md)
- [CICD deployment guide](docs/cicd-deployment-guide.md)
- [Local deployment guide](docs/local-deployment-guide.md)
- [Azure Cosmos DB thoughput and indexing policy](azure-cosmos-container-guide.md)