# `insurance_etl` custom library

`insurance_etl` is the reusable Python library behind the MIB Insurance Data Publisher. It runs in Databricks, reads prepared insurance data from Unity Catalog, creates vehicle-level serving documents, and publishes them to Azure Cosmos DB.

This guide explains the library’s components and how they work together. It is intended for developers, operators, and collaborators who need a concise technical reference.

## Library goals

- Build a current serving view of insurance data by VRM and policy.
- Support a large initial publication and smaller recurring updates.
- Keep Cosmos DB writes idempotent through upserts.
- Advance the source watermark only after successful publication.
- Record operational metrics and failures.
- Keep reusable logic in the Python package rather than in notebooks.

The library prepares and publishes data. It is not the authoritative source and does not perform deep source-data-quality remediation.

## Component overview

```mermaid
flowchart LR
    CFG[config]
    EXT[extraction]
    SQL[packaged SQL]
    MAP[mapping]
    COS[cosmos writer]
    WM[watermark]
    AUD[audit]
    ORCH[orchestration]

    CFG --> ORCH
    ORCH --> WM
    ORCH --> EXT
    EXT --> SQL
    EXT --> MAP
    MAP --> COS
    COS --> AUD
    COS --> WM
    ORCH --> AUD
```

The main runtime path is:

```text
orchestration
  → watermark
  → extraction
  → mapping
  → Cosmos writer
  → audit and watermark commit
```

## Package structure

```text
src/insurance_etl/
├── audit/
│   ├── monitoring.py       Operational monitoring helpers
│   └── store.py            Upload-audit table access
├── config/
│   └── settings.py         Typed runtime configuration
├── cosmos/
│   └── writer.py           Cosmos DB upload clients and metrics
├── extraction/
│   └── incremental.py      Packaged SQL extraction entry point
├── mapping/
│   └── cosmos_document.py  Source-row to Cosmos-document mapping
├── orchestration/
│   ├── lane1.py            Lane 1 workflow coordination
│   ├── lane2.py            Lane 2 scaffold
│   └── setup.py            Control-table setup
├── shared/
│   └── models.py           Shared metrics and exceptions
├── sql/
│   └── lane1_extract.sql   Packaged source extraction SQL
├── watermark/
│   └── store.py             Watermark history access
├── notebook.py              Databricks widget helpers
└── __init__.py
```

Databricks notebooks are entry points. The reusable behaviour belongs in the package under `src/insurance_etl/`.

## Configuration component

File: `src/insurance_etl/config/settings.py`

The configuration component converts runtime values into typed settings used by the rest of the library.

It groups settings into:

- `SourceTables`: source catalog, schemas, and Navigate table names.
- `ControlTables`: watermark and audit table names.
- `CosmosSettings`: Cosmos endpoint, database, container, credential, concurrency, and retry settings.
- `RuntimeSettings`: the complete configuration passed into orchestration.

This keeps environment-specific values outside the business logic.

## Extraction component

File: `src/insurance_etl/extraction/incremental.py`

`IncrementalExtractor` loads the packaged SQL file and executes it with Spark parameter markers. It receives the current watermark and returns a Spark DataFrame of candidate records.

```python
extractor = IncrementalExtractor(spark, settings.source)
candidates = extractor.extract(current_watermark)
```

The extractor does not build Cosmos documents or write data. Its responsibility is to obtain the source rows required by the current run.

## SQL component

File: `src/insurance_etl/sql/lane1_extract.sql`

The SQL combines personal and fleet vehicle data with policy, policyholder, named-driver, organisation, and Class of Use data.

It also contains source-specific logic for:

- current-record selection;
- personal and fleet joins;
- VRM normalization;
- usage-flag derivation;
- insurer and organisation fallback values;
- policy flag defaults;
- incremental filtering using `created_on` and `updated_on`.

The SQL already performs some standardisation, so equivalent transformations should not be duplicated in Python without a clear reason.

## Mapping component

File: `src/insurance_etl/mapping/cosmos_document.py`

`build_cosmos_documents` converts source rows into the serving document expected by Cosmos DB.

The document ID is composed from the normalized VRM and policy number:

```text
id = normalized_vrm + "-" + normalized_policy_number
```

Example:

```text
VZ TZ 107 + EEYYEG56TES107
→ VZTZ107-EEYYEG56TES107
```

The normalized VRM remains the Cosmos DB partition key. This groups documents by vehicle while allowing the document identity to include policy information.

The payload contains:

- vehicle and policy identifiers;
- policy dates and status fields;
- insurer and Class of Use information;
- usage indicators;
- nested policyholder details;
- six nested named-driver slots;
- source and upload timestamps.

Each named-driver slot has the same `name`, `dob`, and `excluded` fields:

```json
{
  "name": "",
  "dob": "",
  "excluded": ""
}
```

The mapper is responsible for document shape. It should not introduce business decisions that belong in the source SQL or downstream API.

## Cosmos writer component

File: `src/insurance_etl/cosmos/writer.py`

`CosmosWriter` is the distributed Spark-to-Cosmos publisher used by the historical-load path. It uploads mapped documents using the Azure Cosmos Python SDK.

The writer:

1. Repartitions documents across Spark workers.
2. Creates one asynchronous Cosmos client per Spark worker/partition.
3. Applies bounded concurrency and wave buffering.
4. Performs idempotent upserts.
5. Captures request charge and per-partition metrics.
6. Aggregates attempted, succeeded, failed, duration, request-charge, and watermark metrics on the driver.
7. Raises `CosmosWriteError` when one or more writes fail.

Conceptually, the historical writer works as follows:

```mermaid
flowchart LR
    A[Mapped Spark DataFrame] --> B[Repartition across workers]
    B --> C1[Worker 1 async Cosmos client]
    B --> C2[Worker 2 async Cosmos client]
    B --> C3[Worker N async Cosmos client]
    C1 --> D[Bounded upsert waves]
    C2 --> D
    C3 --> D
    D --> E[Aggregate upload metrics]
```

Important runtime controls include Spark write partitions, maximum concurrent requests, operation buffer size, and Cosmos retry count.

The writer does not decide which records are valid. It receives documents from the mapping component and writes them.

### Why the writer is used for historical loads only

The distributed design creates Cosmos clients inside Spark worker closures. This is appropriate for a large initial publication because it keeps documents distributed and avoids collecting the full dataset on the driver.

However, the current serverless architecture has an authentication limitation. The approved Databricks service-credential provider is obtained on the driver and cannot safely be serialized and sent inside Spark worker closures. The historical writer instead uses a worker-compatible Cosmos credential supplied through the existing runtime configuration.

For hourly updates, the application therefore uses `notebooks/hourly_delta_ingestion_nb.py` rather than `CosmosWriter`:

```mermaid
flowchart LR
    A[Hourly delta DataFrame] --> B[toLocalIterator]
    B --> C[Driver-side bounded batches]
    C --> D[One async Cosmos client on driver]
    D --> E[Cosmos upserts]
    E --> F[Commit watermark after success]
```

The hourly notebook:

- obtains the approved Databricks service credential on the driver;
- never sends that credential to Spark workers;
- streams rows instead of collecting the complete delta into driver memory;
- uploads bounded batches with asynchronous requests;
- persists every document-level failure through `UnityCatalogUploadFailureStore`;
- applies the same 2% failure threshold as historical ingestion;
- commits the watermark when the hourly batch succeeds within that threshold.

This split is deliberate:

| Workload | Publisher | Reason |
|---|---|---|
| Historical load | `CosmosWriter` | Large volume benefits from distributed Spark workers and parallel uploads. |
| Hourly delta | `hourly_delta_ingestion_nb.py` | Smaller batches can use the driver-held service credential safely while sharing failure policy and persistence. |

The driver-centric hourly approach is not intended for the initial publication of tens of millions of records. Its practical limits are driver memory, driver network throughput, execution time, and the size of the hourly delta.

## Watermark component

File: `src/insurance_etl/watermark/store.py`

`UnityCatalogWatermarkStore` maintains append-only watermark history in a Unity Catalog Delta table.

Its responsibilities are:

- create the table when required;
- read the latest watermark for the pipeline;
- prevent a watermark from moving backwards;
- refuse to overwrite a newer watermark written by another run;
- commit a new watermark after a successful upload.

The watermark is a processing checkpoint, not a record of source-data quality.

## Audit component

File: `src/insurance_etl/audit/store.py`

`UnityCatalogUploadAuditStore` records the result of each publishing run.

It stores the run ID, pipeline name, lane, status, source and target watermarks, row counts, Cosmos request charge, upload duration, error details, and audit timestamp.

Failure auditing is best effort. If the audit write itself fails, the original application error remains the primary failure.

## Orchestration component

Files:

- `src/insurance_etl/orchestration/lane1.py`
- `src/insurance_etl/orchestration/lane2.py`
- `src/insurance_etl/orchestration/setup.py`

### Lane 1

Lane 1 coordinates the complete publishing sequence:

```mermaid
sequenceDiagram
    participant O as Lane 1
    participant W as Watermark store
    participant E as Extractor
    participant M as Mapper
    participant C as Cosmos writer
    participant A as Audit store

    O->>W: Read watermark
    O->>E: Extract changed rows
    E-->>O: Candidate DataFrame
    O->>M: Build documents
    M-->>O: Cosmos document DataFrame
    O->>C: Upsert documents
    C-->>O: Upload metrics
    O->>W: Commit watermark
    O->>A: Record result
```

The current processing stages are:

```text
read_watermark
extract
map_documents
write_cosmos
commit_watermark
```

If a stage fails, the run ID and stage are logged, a failure audit is attempted, and the exception is re-raised.

### Lane 2

Lane 2 is currently a scaffold for future recovery and reconciliation behaviour. It does not yet implement historical comparison or repair logic.

### Setup

`setup.py` creates the watermark and upload-audit tables when they do not already exist.

## Databricks entry points

The notebooks under `notebooks/` are Databricks task entry points. Most are intentionally thin and delegate reusable behaviour to the installed library. The hourly notebook also contains the driver-side upload loop because that path must keep the approved service credential on the driver. They provide Databricks-specific context such as `dbutils`, widgets, task values, Spark, and service credentials.

Their roles are:

- `setup_control_tables.py` reads control-table parameters and calls `orchestration.setup.ensure_control_tables` to create the watermark, upload-audit, and upload-failure tables when needed.
- `route_ingestion.py` reads the latest watermark state and sets the Databricks task value used to choose the historical-load or hourly-delta branch. It fails when a watermark row exists with a `NULL` value because the workflow state is ambiguous.
- `lane1_entrypoint.py` loads widget values, obtains the configured Cosmos credential from the Databricks secret scope, builds `RuntimeSettings`, and calls `orchestration.lane1.run_lane1`. This is the distributed historical-load entry point.
- `hourly_delta_ingestion_nb.py` loads hourly settings, obtains the Databricks service credential on the driver, extracts the delta, maps documents, streams them with `toLocalIterator`, uploads bounded asynchronous batches, persists individual failures, applies the shared 2% policy, records metrics, and commits the watermark when permitted.
- `lane2_entrypoint.py` calls the Lane 2 status function. Lane 2 is currently a scaffold for future recovery and reconciliation processing.

Shared configuration, extraction, mapping, watermark, audit, and historical Cosmos-writing logic belongs in `src/insurance_etl/`.

## Installation and local development

The package targets Python 3.10–3.12.

Install dependencies:

```bash
python -m pip install -r requirements.txt
```

Run local checks:

```bash
ruff format --check .
ruff check .
python -m pytest
python -m build --wheel
```

The wheel includes the `insurance_etl` package and SQL files under `insurance_etl/sql/`.

## Contribution guidance

When changing the library:

1. Identify the component responsible for the behaviour.
2. Keep reusable logic in `src/insurance_etl/`.
3. Keep notebooks thin.
4. Add or update tests for the affected contract.
5. Run formatting, linting, tests, and the wheel build.
6. Update this guide when component responsibilities or document behaviour changes.
7. Increment the package version for a deployable wheel change.

Changes to Cosmos document fields should be reviewed with downstream consumers before release.
