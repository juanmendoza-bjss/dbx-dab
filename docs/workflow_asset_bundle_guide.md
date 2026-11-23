# Insurance Data Publisher Workflow and Asset Bundle Guide

This document explains how the Databricks Asset Bundle deploys the insurance data publisher workflow.

## Workflow purpose

The workflow publishes insurance data from Unity Catalog source tables to Azure Cosmos DB. It supports two paths:

- `publish_incremental`: the distributed historical-load path.
- `hourly_delta_ingestion`: the driver-centric hourly delta path.

The router selects the path by reading the watermark store.

~~~mermaid
flowchart TD
    A[Workflow starts] --> B[setup_control_tables]
    B --> C[route_ingestion]
    C --> D{is_historical_load?}
    D -- true --> E[publish_incremental<br/>Historical load]
    D -- false --> F[hourly_delta_ingestion<br/>Hourly delta]
    D -- invalid NULL watermark --> G[Workflow fails]
~~~

## Task definitions

### `setup_control_tables`

Notebook: `notebooks/setup_control_tables.py`

This task creates the watermark and Cosmos upload-audit tables if they do not already exist. The tables are created in the configured control catalog and schema, such as `nonprod_bronze.tpi_landing`.

It runs first and can be retried once after 60 seconds.

### `route_ingestion`

Notebook: `notebooks/route_ingestion.py`

The router reads the latest watermark row for the pipeline and sets the task value `is_initial_load`:

| Watermark state | Task value | Selected path |
|---|---:|---|
| No row exists | `true` | Historical load |
| Row exists with a timestamp | `false` | Hourly delta |
| Row exists with `NULL` watermark | Not set | Workflow fails |

The task value is written with:

~~~python
dbutils.jobs.taskValues.set(
    key="is_initial_load",
    value=is_initial_load,
)
~~~

### `is_historical_load`

This is a Databricks `condition_task`. It compares the router’s task value with the string `true`:

~~~yaml
condition_task:
  op: EQUAL_TO
  left: "{{tasks.route_ingestion.values.is_initial_load}}"
  right: "true"
~~~

Only one ingestion task can run for a workflow execution.

### `publish_incremental`

Notebook: `notebooks/lane1_entrypoint.py`

Despite its task name, this is the original distributed Spark writer used for the historical load. It reads a Cosmos connection string from a Databricks secret, repartitions documents across Spark workers, creates an asynchronous Cosmos client in each worker, uploads documents, aggregates metrics, commits the watermark, and writes an audit record.

This path is intended for the large initial publication.

#### Required permissions

These permissions must be granted to the identity that executes the workflow. In normal deployments, this is the service principal configured under `run_as`. For a manual DEV deployment where `run_as` is not explicitly set, they must instead be granted to the Databricks user running the workflow.

The historical-load identity requires:

- Permission to run the Databricks job and access its notebooks.
- `USE CATALOG` on the source catalog.
- `USE SCHEMA` on the source schema.
- `SELECT` on every Navigate source table needed by TPIS.
- `USE CATALOG` on the control catalog.
- `USE SCHEMA` on the control schema.
- `CREATE TABLE` on the control schema, because the setup task creates the control tables when they do not exist.
- `SELECT` and `MODIFY` on the watermark table.
- `SELECT` and `MODIFY` on the Cosmos upload-audit table.
- Permission to read the configured Databricks secret scope and secret key.

### `hourly_delta_ingestion`

Notebook: `notebooks/hourly_delta_ingestion_nb.py`

This is the driver-centric hourly process. It requires an existing watermark, uses the Databricks service credential on the driver, streams documents with `toLocalIterator(...)`, uploads bounded batches asynchronously, persists individual failures, applies the 2% failure threshold, and records the resulting status in the audit and failure tables.

It is intended for hourly batches, not the initial load of tens of millions of records.

#### Required permissions

These permissions must be granted to the identity that executes the workflow. In normal deployments, this is the service principal configured under `run_as`. For a manual DEV deployment where `run_as` is not explicitly set, they must instead be granted to the Databricks user running the workflow.

The hourly delta identity requires:

- Permission to run the Databricks job and access its notebooks.
- `USE CATALOG` on the source catalog.
- `USE SCHEMA` on the source schema.
- `SELECT` on every Navigate source table needed by TPIS.
- `USE CATALOG` on the control catalog.
- `USE SCHEMA` on the control schema.
- `CREATE TABLE` on the control schema, because the setup task creates the control tables when they do not exist.
- `SELECT` and `MODIFY` on the watermark table.
- `SELECT` and `MODIFY` on the Cosmos upload-audit table.
- `SELECT` and `MODIFY` on the Cosmos upload-failure table.
- Unity Catalog `ACCESS` on the configured Databricks service credential.

The managed identity represented by the Access Connector must separately have the required Cosmos DB data-plane role on the target Cosmos DB account, normally:

```text
Cosmos DB Built-in Data Contributor
```

## Asset Bundle structure

The bundle entry point is `databricks.yml`.

~~~text
dbx-dab/
├── databricks.yml
├── pyproject.toml
├── src/insurance_etl/
├── notebooks/
│   ├── setup_control_tables.py
│   ├── route_ingestion.py
│   ├── lane1_entrypoint.py
│   └── hourly_delta_ingestion_nb.py
├── resources/
│   ├── serverless_lane1.job.yml
│   └── targets/targets.yml
└── dist/*.whl
~~~

### `databricks.yml`

The root file:

1. Names the bundle.
2. Includes the workflow and target definitions.
3. Defines the Python wheel artifact.
4. Defines variables passed to the workflow tasks.
5. Specifies which notebooks and source files are synchronised.

The wheel is built with:

~~~yaml
artifacts:
  default:
    type: whl
    build: python -m build --wheel
~~~

### `resources/serverless_lane1.job.yml`

This file defines the job name, schedule, serverless environment, wheel dependency, tasks, task dependencies, parameters, timeouts, and retry settings.

The serverless environment loads the built wheel:

~~~yaml
environments:
  - environment_key: default
    spec:
      environment_version: "5"
      dependencies:
        - ../dist/*.whl
~~~

### `resources/targets/targets.yml`

This file supplies environment-specific values. For example:

~~~yaml
nonprod:
  variables:
    source_catalog: nonprod_bronze
    control_catalog: nonprod_bronze
    control_schema: tpi_landing
~~~

The target also supplies the Cosmos endpoint, database, container, service credential name, and historical-writer secret settings.

## Job execution controls

The job currently uses:

~~~yaml
max_concurrent_runs: 1
queue:
  enabled: false
~~~

Only one workflow run can execute at a time. If another scheduled run starts while one is active, it is not queued.

The ingestion tasks use:

~~~yaml
timeout_seconds: 14400
max_retries: 1
min_retry_interval_millis: 60000
~~~

These are Databricks task retries. They are separate from the Cosmos SDK’s `cosmos_retry_total` request-retry setting.

## Configuration flow

~~~mermaid
flowchart TD
    A[Target variables] --> B[Bundle variables]
    B --> C[Task base_parameters]
    C --> D[Notebook widgets]
    D --> E[RuntimeSettings]
    E --> F[Stores and Cosmos client]
~~~

For example:

~~~text
cosmos_retry_total
    ↓
${var.cosmos_retry_total}
    ↓
Task parameter
    ↓
Notebook widget
    ↓
RuntimeSettings.cosmos.retry_total
    ↓
CosmosClient(retry_total=...)
~~~

## Identity and permissions

Production-like targets are intended to use an approved service principal:

~~~yaml
run_as:
  service_principal_name: <nonprod-job-service-principal-id>
~~~

In DEV where `run_as` is not explicitly set, the workflow runs as the user who deploys it, the workflow runs as the user who starts it. That identity then needs Unity Catalog permissions on the source catalog, control catalog, and control schema.

The historical path reads a connection string from a Databricks secret. The hourly path uses the Databricks service credential on the driver. These are separate authentication mechanisms. `ACCESS` allows the workflow identity to use the Unity Catalog service credential; the Cosmos DB data-plane role assigned to the Access Connector's managed identity provides access to Cosmos DB.

## Deployment flow

~~~mermaid
flowchart LR
    A[Source repository] --> B[Bundle validate]
    B --> C[Build wheel]
    C --> D[Sync notebooks and source]
    D --> E[Deploy target workspace]
    E --> F[Run workflow]
    F --> G[Serverless task loads wheel]
~~~

Changes to Python modules or packaged SQL require the wheel to be rebuilt before the deployed workflow can use them. Notebook-only changes require the notebook to be synchronised and redeployed.

## Operational outcomes

| Outcome | Audit status | Watermark behavior |
|---|---|---|
| Successful ingestion | `SUCCEEDED` | Advances to the latest processed source timestamp |
| No delta rows | `NO_DATA` | Does not advance |
| Cosmos upload failure | `FAILED`, when the audit write succeeds | Does not advance |
| Watermark commit failure | `FAILED`, when the audit write succeeds | Not considered committed |
| Credential or configuration failure before stores are created | An audit row may not exist | Does not advance |

## Key takeaway

The Asset Bundle packages the workflow definition, notebooks, Python wheel, variables, and target-specific identities into one deployable unit. The workflow uses the watermark router to choose between the distributed historical-load writer and the driver-centric hourly delta writer, while the watermark and audit tables provide shared control and operational records.
