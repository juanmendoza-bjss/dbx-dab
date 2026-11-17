# Cosmos Writer Client Guide

How the Databricks Spark pipeline publishes historical insurance records to Azure Cosmos DB.

The Cosmos writer is a distributed Spark-to-Cosmos publishing stage that creates an asynchronous Cosmos client in each Spark worker, performs bounded-concurrency upserts, collects operational metrics, and advances the watermark only after all document writes succeed.

## Main design

~~~mermaid
flowchart LR
 A[Read latest watermark] --> B[Extract rows using watermark]
 B --> C[Build Cosmos documents]
 C --> D[Repartition across Spark workers]
 D --> E[Create async client per worker partition]
 E --> F[SDK retries eligible transient failures]
 F --> G[Upsert documents concurrently]
 G --> H{Any failed documents?}
 H -- No --> I[Commit maximum source watermark]
 I --> J{Watermark commit succeeds?}
 J -- Yes --> K[Write SUCCEEDED audit]
 J -- No --> L[Write FAILED audit]
 L --> M[Fail workflow]
 H -- Yes --> N[Write FAILED audit]
 N --> O[Keep previous watermark]
 O --> M
~~~

## Where the writer fits

Lane 1 reads the last successful watermark, extracts changed records, maps them into serving documents, writes them to Cosmos DB, records an audit event, and commits the watermark only after every write succeeds.

Relevant files:

- src/insurance_etl/cosmos/writer.py
- src/insurance_etl/mapping/cosmos_document.py
- src/insurance_etl/orchestration/lane1.py
- src/insurance_etl/shared/models.py

## Step by step

### 1 Build the document input

The mapper creates document_json, the JSON sent to Cosmos, and source_watermark, the timestamp used for incremental processing. Each document uses the vehicle registration mark, or VRM, as both id and vrm. The source watermark is the later of created_on and updated_on.

### 2 Repartition the Spark DataFrame

Spark stores a DataFrame as a set of partitions. Each partition is a portion of the rows that can be processed independently by a Spark worker.

The `cosmos_write_partitions` setting controls how many partitions the writer creates before uploading to Cosmos DB. The writer uses `repartition(...)` to spread the documents across those partitions:

~~~python
documents.repartition(settings.write_partitions)
~~~

This is done so that the upload work can run in parallel across Spark workers. Each worker processes its assigned partition and creates its own asynchronous Cosmos client. The setting does not control the number of Cosmos requests made by the whole job; it controls how the Spark work is divided.

Documents are not collected into the driver.

~~~text
Spark driver
    |
    +-- Spark partition 1 --> worker --> Cosmos client --> writes
    +-- Spark partition 2 --> worker --> Cosmos client --> writes
    +-- Spark partition 3 --> worker --> Cosmos client --> writes
~~~

### 3 Create an asynchronous Cosmos client

Each Spark worker process creates an asynchronous Cosmos client while processing a partition. The client uses the connection-string credential supplied through `RuntimeSettings`. The credential is created on the driver from a Databricks secret and is not a Unity Catalog service-credential provider.

~~~python
async with CosmosClient(
    settings.endpoint,
    credential=settings.credential,
    retry_total=settings.retry_total,
) as client:
    container = (
        client
        .get_database_client(settings.database)
        .get_container_client(settings.container)
    )
~~~

The historical writer currently obtains its Cosmos credential in the notebook:

~~~python
cosmos_credential = dbutils.secrets.get(
    scope=values["cosmos_secret_scope"],
    key=values["cosmos_key_secret"],
)

settings = RuntimeSettings.from_mapping(
    values,
    cosmos_credential=cosmos_credential,
)
~~~

The environment-specific scope and key are configured in the bundle, for example:

~~~yaml
cosmos_secret_scope: tpi-dev-cosmos
cosmos_key_secret: tpi-dev-cosdb-key
~~~

The scope may be backed by Azure Key Vault. That changes where the secret is stored, but it does not change the connection-string authentication model. The Unity Catalog service credential used by the driver-centric hourly process is not used by this historical worker-centric writer because the provider cannot safely be placed in Spark worker closures.

### 4 Decode JSON

The Pandas batch contains JSON strings. The writer converts each string into a Python dictionary before calling the SDK.

~~~text
'{"id": "IVTT006"}'  ->  {"id": "IVTT006"}
~~~

Malformed JSON raises a contextual ValueError; it is not silently skipped.

### 5 Process bounded waves

Each worker may receive more documents than it should send to Cosmos at once. To avoid creating an unlimited number of asynchronous operations, the writer sends each worker's documents in smaller groups called waves.

~~~python
buffer_size = max(
    settings.operation_buffer,
    settings.max_concurrency,
)
~~~

With the current defaults, the wave size is 128 documents. If a worker receives 500 documents, it processes them like this:

~~~text
Wave 1:   1–128
Wave 2: 129–256
Wave 3: 257–384
Wave 4: 385–500
~~~

Each wave is awaited before the next begins.

In simple terms, the worker sends one wave, waits for all requests in that wave to finish, and then sends the next wave. This limits the amount of work held in memory and prevents the worker from opening an uncontrolled number of requests.

The `cosmos_operation_buffer` setting influences the wave size. The actual wave size is the larger of `operation_buffer` and `max_concurrency`:

~~~python
max(operation_buffer, max_concurrency)
~~~

The wave size is not the number of active requests. The `cosmos_max_concurrency` setting limits how many requests can be active at the same time within one worker partition. For example, a wave of 128 documents with a concurrency of 32 runs up to 32 requests at once; the remaining documents wait inside the same wave.

### 6 Upsert concurrently

Within a wave, the writer calls upsert_item asynchronously. An asyncio semaphore limits active requests to max_concurrency per worker. An upsert creates a document if its ID is new, or updates it if the ID already exists.

~~~python
await container.upsert_item(
    document,
    response_hook=response_hook,
)
~~~

### 7 Capture results and RU charges

After each upsert, the writer records whether the document succeeded or failed. Cosmos DB also returns the request charge for the operation in the `x-ms-request-charge` response header. This charge is measured in request units (RU), which represent the amount of Cosmos DB capacity used by the request.

~~~python
# success
(True, 3.5, None)

# failure
(False, 3.5, "CosmosHttpResponseError: status=429; substatus=None; activity_id=None; message=HTTP 429: throttled")
~~~

The example above means that the upsert failed, but the request used 3.5 RU before failing. The writer keeps up to five representative error messages for each Spark batch so that the run can be diagnosed without printing every individual error.

Cosmos HTTP errors are handled separately from other exceptions. Where the SDK provides them, the error message includes the HTTP status, substatus, activity ID, and exception message.

### 8 Aggregate metrics on the driver

Workers return metrics rather than documents. Spark aggregates them on the driver.

| Metric | Meaning |
|---|---|
| attempted | Number of documents processed |
| succeeded | Successful upserts |
| failed | Failed upserts |
| request_charge | Total Cosmos RU charge |
| duration_ms | Duration |
| max_source_watermark | Latest source timestamp |
| error_message | Representative errors |

### 9 Fail the write if anything failed

If failed is greater than zero, the writer raises `CosmosWriteError` with the aggregate metrics. Individual requests are not retried by an application-level loop. The Azure Cosmos SDK may retry eligible transient failures according to `retry_total`; if the request still fails, the document is counted as failed.

~~~python
if metrics.failed:
    raise CosmosWriteError(
        f"Cosmos upload failed for {metrics.failed} "
        f"of {metrics.attempted} documents",
        metrics,
    )
~~~

### 10 Commit the watermark only after success

Lane 1 commits `max_source_watermark` only after every Cosmos upsert succeeds. If the upload contains failed documents, the watermark is not advanced. If the watermark commit itself fails, the run is treated as failed and a best-effort `FAILED` audit record is attempted.

~~~python
metrics = CosmosWriter(settings.cosmos).write(documents)

if metrics.attempted and metrics.max_source_watermark is not None:
    watermark_store.commit(
        previous_value=current_watermark,
        new_value=metrics.max_source_watermark,
        run_id=run_id,
    )
~~~

The final `SUCCEEDED` or `NO_DATA` audit is written after the watermark commit. Audit writes are not transactionally coupled with Cosmos writes or the watermark store.

## Example document shape

A source row for vehicle IVTT006 becomes similar to:

~~~json
{
  "id": "IVTT006",
  "vrm": "IVTT006",
  "datasetVersion": "2026-09-04T10:20:30.123456+00:00",
  "payload": {
    "policy_nbr": "GTG52856TES010",
    "eff_date": "2025-12-30",
    "exp_date": "2026-12-30",
    "insurer": "AVIVA INS LTD",
    "policyholder": {
      "name": "Mr Scott Graham",
      "dob": "1963-03-28",
      "postcode": "SW3 2DB"
    },
    "named_drivers": {
      "named_driver_1": {
        "name": "Jamie Graham",
        "dob": "2000-06-15",
        "excluded": "N"
      }
    }
  }
}
~~~

Dates are formatted as YYYY-MM-DD, null fields are retained, up to six named drivers are included, and source_watermark remains outside the JSON payload.

## End-to-end sequence

~~~mermaid
sequenceDiagram
 participant S as Spark
 participant W as Worker
 participant C as Cosmos DB
 participant D as Driver
 participant U as Watermark store
 participant A as Audit store
 S->>W: Send partition of JSON documents
 W->>W: Create async client using Databricks-secret credential
 loop Each batch and wave
   W->>C: Upsert documents concurrently
   C-->>W: Result, RU charge, or error
   W->>W: SDK retries eligible transient failures
 end
 W-->>S: Return batch metrics
 S-->>D: Aggregate metrics
 alt One or more documents fail
   D->>A: Attempt FAILED audit
   D-->>D: Do not advance watermark
   D-->>D: Raise CosmosWriteError
 else All writes succeed
   D->>U: Commit maximum watermark
   alt Watermark commit succeeds
     D->>A: Write SUCCEEDED audit
   else Watermark commit fails
     D->>A: Attempt FAILED audit
     D-->>D: Fail workflow
   end
 end
~~~

## Common cases

| Case | Writer result | Watermark |
|---|---|---|
| 500 documents all succeed | 500 succeeded; metrics returned | Advances |
| 497 succeed and 3 fail | Raises `CosmosWriteError`; failure audit attempted | Stays unchanged |
| No source rows | Zero attempted; no error | Does not advance; audit is NO_DATA |
| Malformed JSON | Raises contextual `ValueError`; failure audit attempted | Does not advance |
| Watermark commit fails | Failure audit attempted; exception re-raised | Not considered successfully committed |
| Final audit write fails | Failure logged and exception re-raised | Depends on whether commit already succeeded |
| Rerun after partial failure | Successful upserts may repeat safely | Failed source window is extracted again |

## Scaling and configuration

| Setting | Default | Purpose |
|---|---:|---|
| cosmos_write_partitions | 16 | Distributed Spark parallelism; environment configuration may override this |
| cosmos_max_concurrency | 32 | Simultaneous requests per worker |
| cosmos_operation_buffer | 128 | Documents scheduled in one async wave |
| cosmos_retry_total | 9 | Maximum retry count supplied to the Azure SDK for eligible retryable failures |

Approximate aggregate concurrency:

~~~text
active Spark worker processes × max_concurrency per worker
~~~

For example, 8 active workers and concurrency 32 produce an upper-bound estimate of approximately 256 concurrent requests. Actual concurrency may be lower because of Spark scheduling, partition availability, SDK behavior, throttling, and resource limits. Increasing concurrency can improve throughput but also increases throttling risk.

## Retry and consistency behavior

The Cosmos client is configured with `retry_total`. The SDK handles eligible transient failures, such as throttling, according to its retry policy. The writer does not have a separate application-level retry loop for individual documents. If the SDK ultimately returns an error, the document is marked as failed and contributes to the aggregate failure metrics.

Databricks may retry the entire task according to the job configuration. This is different from a Cosmos request retry: a task retry reruns the extraction, mapping, and upload flow and may repeat successful upserts from the previous attempt.

The writer uses idempotent upserts:

~~~text
Same VRM + same container
          |
          v
Update the existing document, not a duplicate
~~~

This is pipeline-level atomicity, not one Cosmos transaction across all records. Some documents can be written before another fails; the unchanged watermark lets the next run replay the source window safely.

### Operational failure reporting

The historical process records the outcome of each run in the Unity Catalog audit table. The status can be `SUCCEEDED`, `NO_DATA`, or `FAILED`.

When something goes wrong, the process makes a best-effort attempt to record a `FAILED` audit row:

~~~python
try:
    audit_store.record(...)
except Exception:
    LOGGER.exception("Failed to write failure audit run_id=%s", run_id)
~~~

If writing that failure row also fails, the process logs the audit-writing problem but keeps the original ingestion error as the main error. In that situation, the job logs are the fallback source of information.

The final `SUCCEEDED` or `NO_DATA` audit write is also handled by the outer orchestration code. If it fails, the problem is logged and the job fails. Audit records are not part of the same transaction as the Cosmos writes or the watermark update.

## Operational metrics

UploadMetrics contains attempted, succeeded, failed, request_charge, duration_ms, max_source_watermark, and error_message. The orchestration layer records these values in the Unity Catalog upload-audit table for monitoring throughput, RU consumption, partial failures, throttling, and run duration.

## Code map

| Component | Responsibility |
|---|---|
| src/insurance_etl/mapping/cosmos_document.py | Maps source rows into JSON and calculates source_watermark |
| src/insurance_etl/cosmos/writer.py | Distributes, decodes, asynchronously upserts, and aggregates metrics |
| src/insurance_etl/orchestration/lane1.py | Controls watermark commit and audit behavior |
| src/insurance_etl/shared/models.py | Defines UploadMetrics and CosmosWriteError |
| tests/test_cosmos_writer_error_handling.py | Verifies success, failures, RU capture, malformed JSON, and chunking |

## Key takeaway

The writer distributes JSON documents across Spark workers, uploads them to Cosmos DB in bounded asynchronous waves, aggregates the results, and uses the watermark commit rule to make partial failures recoverable and reruns safe.
