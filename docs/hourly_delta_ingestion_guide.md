# Hourly Delta Ingestion Guide

How the driver-centric hourly process publishes changed insurance records to Azure Cosmos DB.

## Why a new hourly approach is needed

The original Cosmos writer was designed around distributed Spark workers. Each worker creates an asynchronous Cosmos client and uploads its Spark partition.

That design creates an authentication limitation for the current serverless architecture. The approved Databricks service credential provider is obtained on the driver, but it cannot safely be serialised and sent inside Spark worker closures.

The new hourly process uses a different execution model:

- Spark continues to extract and map the data.
- The driver streams the resulting documents using `toLocalIterator(...)`.
- One asynchronous Cosmos client is created on the driver.
- The driver uploads documents with bounded concurrency.
- The Databricks service credential remains on the driver and is never sent to Spark workers.

This approach is intended for hourly delta batches, not the initial publication of tens of millions of records. It solves the service-credential and worker-serialisation problem while keeping the workload small enough for driver-side processing.

## What the approach solves

The hourly delta process provides:

- Driver-side use of the approved Databricks service credential.
- No Cosmos credential object inside a Spark worker closure.
- Asynchronous Cosmos requests without creating one client per worker.
- Bounded memory use through streaming and batching.
- Aggregate upload metrics rather than one log message per request.
- Watermark advancement when the delta succeeds within the 2% failure threshold.
- Persistence of every document-level failure in the configured failure table.
- `SUCCEEDED_WITH_FAILURES` and `FAILED_PENDING_RECOVERY` statuses based on that threshold.
- Audit records for successful, failed, and no-data runs.

## When the hourly delta process runs

The workflow router reads the watermark store before selecting an ingestion path.

~~~mermaid
flowchart TD
    A[Workflow starts] --> B[Control tables check]
    B --> C[Router reads latest watermark]
    C --> D{Does a valid watermark row exist?}
    D -- No row --> E[Historical-load path]
    D -- Row with timestamp --> F[Hourly delta path]
    D -- Row with NULL value --> G[Fail: invalid watermark state]
    F --> H[Hourly delta ingestion notebook]
~~~

The hourly process requires a previous successful watermark. It is not an initial-load process. If no watermark exists, the workflow selects the historical-load path. If a row exists but its `watermark_value` is `NULL`, the state is invalid and the workflow stops.

## Main design

~~~mermaid
flowchart LR
    A[Read latest watermark] --> B[Extract changed rows]
    B --> C[Build Cosmos documents]
    C --> D[Stream documents to driver]
    D --> E[Create one async Cosmos client]
    E --> F[Upload bounded batches concurrently]
    F --> G[Aggregate upload metrics]
    G --> H{Any failed documents?}
    H -- Yes --> I[Write FAILED audit]
    I --> J[Keep previous watermark]
    J --> K[Fail workflow]
    H -- No --> L{Documents attempted?}
    L -- No --> M[Write NO_DATA audit]
    L -- Yes --> N[Commit maximum source watermark]
    N --> O{Commit succeeds?}
    O -- No --> P[Write FAILED audit]
    P --> K
    O -- Yes --> Q[Write SUCCEEDED audit]
    M --> R[Finish successfully]
    Q --> R
~~~

## Components

| Component | Responsibility |
|---|---|
| `notebooks/hourly_delta_ingestion_nb.py` | Reads parameters, obtains the service credential, extracts the delta, streams documents, uploads them, persists individual failures, and commits the watermark according to the 2% policy |
| `src/insurance_etl/extraction/incremental.py` | Loads the packaged SQL and extracts records after the current watermark |
| `src/insurance_etl/mapping/cosmos_document.py` | Maps source rows into the Cosmos document contract |
| `src/insurance_etl/config/settings.py` | Provides `RuntimeSettings` and `CosmosSettings` |
| `src/insurance_etl/watermark/store.py` | Reads and commits watermarks |
| `src/insurance_etl/audit/store.py` | Records upload outcomes and metrics |

## Step-by-step flow

### 1. Read workflow parameters

The notebook receives the source, control-table, Cosmos, service-credential, batch-size, concurrency, and retry settings from the Databricks workflow.

Important hourly settings include:

~~~yaml
cosmos_endpoint: <Cosmos account endpoint>
cosmos_database: <database name>
cosmos_container: <container name>
dbx_service_credential_name: <Databricks service credential>
cosmos_retry_total: 9
hourly_delta_batch_size: 250
hourly_delta_max_concurrency: 8
upload_failure_table: insurance_cosmos_upload_failures
~~~

### 2. Obtain the service credential on the driver

The notebook obtains the existing Databricks service credential through `dbutils.credentials`:

~~~python
cosmos_credential = dbutils.credentials.getServiceCredentialsProvider(
    values["dbx_service_credential_name"]
)
~~~

The credential is passed to `RuntimeSettings` and remains on the notebook driver. It is not included in a Spark transformation or worker closure.

If credential acquisition fails, the notebook logs the stage and credential name, then raises a clear `RuntimeError`. The failure occurs before the audit store is created, so it is reported through the workflow logs rather than the audit table.

### 3. Read the latest successful watermark

The notebook creates a `UnityCatalogWatermarkStore` and reads the latest watermark for the pipeline.

~~~text
Previous successful watermark
              ↓
Extract records changed after that value
~~~

If the watermark is missing, the hourly process stops. This prevents the hourly process from accidentally behaving like an initial load.

### 4. Extract the hourly delta

The `IncrementalExtractor` loads the packaged `lane1_extract.sql` query from the wheel and supplies the current watermark as a parameter.

The normal delta filter is conceptually:

~~~sql
WHERE CAST(:watermark_value AS TIMESTAMP) IS NULL
   OR created_on > CAST(:watermark_value AS TIMESTAMP)
   OR updated_on > CAST(:watermark_value AS TIMESTAMP)
~~~

For the hourly process, a valid watermark is required, so the practical behavior is to select records created or updated after the last successful checkpoint.

### 5. Build Cosmos documents

The existing document mapper converts each source row into the established Cosmos document contract.

Each mapped row contains:

- `document_json`: the JSON sent to Cosmos DB.
- `source_watermark`: the effective source timestamp used for the next checkpoint.

The source watermark is the later of `created_on` and `updated_on`.

### 6. Stream documents to the driver

The notebook uses:

~~~python
documents.toLocalIterator(prefetchPartitions=False)
~~~

This does not collect the complete DataFrame into driver memory. Spark makes rows available to the driver progressively, allowing the notebook to build a limited local batch and upload it before requesting more rows.

~~~text
Spark DataFrame
      |
      | rows arrive progressively
      v
Driver iterator
      |
      v
Local batch of documents
      |
      v
Async Cosmos upload
~~~

The driver still performs the network upload, so this approach is appropriate for hourly batches whose size and duration are suitable for the driver.

### 7. Create one asynchronous Cosmos client

The notebook passes the wheel’s `CosmosSettings` object to the upload function:

~~~python
async with CosmosClient(
    cosmos_settings.endpoint,
    credential=cosmos_settings.credential,
    retry_total=cosmos_settings.retry_total,
) as client:
    container = (
        client
        .get_database_client(cosmos_settings.database)
        .get_container_client(cosmos_settings.container)
    )
~~~

The client is created on the driver. The configured `retry_total` is passed to the Azure Cosmos SDK.

### 8. Upload documents in bounded batches

The notebook accumulates up to `hourly_delta_batch_size` documents, then sends that batch using asynchronous requests. An `asyncio.Semaphore` limits the number of active requests to `hourly_delta_max_concurrency`.

For example, with a batch size of 250 and concurrency of 8:

~~~text
Read up to 250 documents
        ↓
Start up to 8 Cosmos requests at a time
        ↓
Wait for the batch results
        ↓
Read the next batch
~~~

The batch size limits how many documents are held locally for upload. The concurrency setting limits how many requests are active at the same time. Neither setting controls the total number of records in the delta.

### 9. Retry eligible Cosmos failures

The Azure Cosmos SDK applies its retry policy to eligible transient failures, such as throttling, according to `cosmos_retry_total`.

The notebook does not run a separate application-level retry loop for an individual document. If a request still fails after SDK retries, the document is counted as failed. The Databricks task may also retry the entire notebook, which reruns the delta extraction and upload process.

### 10. Capture upload metrics

For each batch, the notebook records metrics in memory and aggregates them at the end of the run. It does not log every batch’s metrics individually.

| Metric | Meaning |
|---|---|
| `attempted` | Number of documents sent for upload |
| `succeeded` | Number of successful upserts |
| `failed` | Number of unsuccessful upserts |
| `request_charge` | Total Cosmos request charge in RU |
| `duration_ms` | Total upload duration |
| `max_source_watermark` | Latest source timestamp seen in the uploaded documents |
| `error_message` | Up to ten representative error messages |

For `CosmosHttpResponseError`, the captured message may include the HTTP status, substatus, activity ID, and exception message when the SDK exposes them. Request charge is captured from the `x-ms-request-charge` response header.

### 11. Decide whether the upload succeeded

If documents fail, the notebook persists every individual failure, including the document JSON, in `upload_failure_table`.

When the failure rate is at or below 2%, it records `SUCCEEDED_WITH_FAILURES` and advances the watermark. When the failure rate is above 2%, it records `FAILED_PENDING_RECOVERY`, leaves the watermark unchanged, and fails the task.

If no documents were found, it records `NO_DATA` and does not advance the watermark.

### 12. Commit the new watermark

After a successful upload, or when failures remain within the 2% limit, the notebook commits the maximum source watermark:

~~~python
watermark_store.commit(
    previous_value=latest_watermark,
    new_value=metrics["max_source_watermark"],
    run_id=run_id,
)
~~~

The watermark is therefore advanced only after the upload is successful according to the configured failure policy.

If the watermark commit fails, the notebook attempts a `FAILED` audit record, logs the problem if that audit write also fails, and raises an error. The run is not considered successfully committed.

### 13. Record the final audit result

After a successful watermark commit, the notebook writes either `SUCCEEDED` or `SUCCEEDED_WITH_FAILURES`. When there are no documents, it writes `NO_DATA`.

Failure audit writes are best effort:

~~~python
try:
    audit_store.record(...)
except Exception:
    LOGGER.exception("Failed to write failure audit run_id=%s", run_id)
~~~

If the final success or `NO_DATA` audit write fails, the notebook logs the failure and the Databricks task fails.

## End-to-end sequence

~~~mermaid
sequenceDiagram
 participant R as Router
 participant D as Driver notebook
 participant S as Spark
 participant C as Cosmos DB
 participant U as Watermark store
 participant A as Audit store

 R->>U: Read latest watermark
 R-->>D: Select hourly delta path
 D->>D: Obtain Databricks service credential
 D->>U: Read latest successful watermark
 D->>S: Extract and map delta records
 S-->>D: Stream rows through local iterator
 D->>D: Build bounded document batch
 D->>C: Upsert documents concurrently
 C-->>D: Results, RU charges, or errors
 D->>D: Aggregate metrics
 alt One or more documents fail
   D->>A: Attempt FAILED audit
   D-->>D: Do not advance watermark
   D-->>R: Fail workflow task
 else All documents succeed
   D->>U: Commit maximum source watermark
   alt Commit succeeds
     D->>A: Write SUCCEEDED audit
   else Commit fails
     D->>A: Attempt FAILED audit
     D-->>R: Fail workflow task
   end
 end
~~~

## Common cases

| Situation | Result | Watermark |
|---|---|---|
| Delta documents all succeed | Aggregate metrics and success audit written | Advances |
| One or more Cosmos requests fail | Failure audit attempted; task fails | Stays unchanged |
| No source rows are returned | `NO_DATA` audit written | Does not advance |
| Service credential cannot be obtained | Error logged; task fails | Unchanged |
| Malformed document JSON | Error captured; task fails | Stays unchanged |
| Watermark commit fails | Failure audit attempted; task fails | Not considered committed |
| Task is retried | Previously successful upserts may run again | Deterministic IDs prevent logical duplicates |

## Configuration

| Setting | Default | Purpose |
|---|---:|---|
| `hourly_delta_batch_size` | 250 | Maximum documents held in one driver-side upload batch |
| `hourly_delta_max_concurrency` | 8 | Maximum active Cosmos requests from the driver |
| `cosmos_retry_total` | 9 | Azure SDK retry allowance for eligible transient failures |
| `upload_failure_table` | `insurance_cosmos_upload_failures` | Unity Catalog table for document-level failures |
| `max_retries` | 1 | Databricks task-level retry count |

The driver-centric design has no `cosmos_write_partitions` setting for the upload itself. Spark still performs the extraction and mapping, but the Cosmos network calls are made from the driver.

## What this approach does not solve

The hourly process has important boundaries:

- It is not intended for the initial load of tens of millions of records.
- Driver memory, network throughput, and execution time limit the size of a practical hourly batch.
- Cosmos writes and watermark updates are not one distributed transaction.
- A failed run can leave some documents written before the failure. A later retry may upsert those documents again.
- The SDK retry count is not a custom retry queue or dead-letter mechanism.
- Audit records and logs show what the application observed, but they do not independently prove that every expected source change existed.

## Key takeaway

The hourly delta process keeps Cosmos authentication and upload activity on the driver, where the approved Databricks service credential can be used safely. It streams a bounded hourly delta from Spark, uploads documents asynchronously with controlled concurrency, persists every document-level failure, applies the same 2% policy as historical ingestion, and advances the watermark when the run is successful under that policy.
