# Cosmos Writer Client Guide

How the Databricks Spark pipeline publishes insurance records to Azure Cosmos DB.

The Cosmos writer is a distributed Spark-to-Cosmos publishing stage that uses asynchronous, rate-bounded upserts, collects operational metrics, and relies on the watermark rule to make retries safe.

## Main design

~~~mermaid
flowchart LR
 A[Read watermark] --> B[Extract changed rows] --> C[Build Cosmos JSON]
 C --> D[Repartition across Spark workers] --> E[Async bounded upserts]
 E --> F{Any failures?}
 F -- No --> G[Commit newest watermark] --> H[Record success audit]
 F -- Yes --> I[Record failed audit] --> J[Keep old watermark]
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

CosmosWriter.write uses cosmos_write_partitions to distribute documents across Spark workers. Documents are not collected into the driver.

~~~text
Spark driver
    |
    +-- Spark partition 1 --> worker --> Cosmos client --> writes
    +-- Spark partition 2 --> worker --> Cosmos client --> writes
    +-- Spark partition 3 --> worker --> Cosmos client --> writes
~~~

### 3 Create an asynchronous Cosmos client

Each worker partition creates one Azure asynchronous client for the configured endpoint, database, and container.

~~~python
async with CosmosClient(
    settings.endpoint,
    credential=settings.credential,
    retry_total=settings.retry_total,
) as client:
    container = client.get_database_client(
        settings.database
    ).get_container_client(settings.container)
~~~

### 4 Decode JSON

The Pandas batch contains JSON strings. The writer converts each string into a Python dictionary before calling the SDK.

~~~text
'{"id": "IVTT006"}'  ->  {"id": "IVTT006"}
~~~

Malformed JSON raises a contextual ValueError; it is not silently skipped.

### 5 Process bounded waves

The writer splits documents into waves:

~~~python
buffer_size = max(
    settings.operation_buffer,
    settings.max_concurrency,
)
~~~

With the defaults, 500 documents are processed as:

~~~text
Wave 1:   1–128
Wave 2: 129–256
Wave 3: 257–384
Wave 4: 385–500
~~~

Each wave is awaited before the next begins.

### 6 Upsert concurrently

Within a wave, the writer calls upsert_item asynchronously. An asyncio semaphore limits active requests to max_concurrency per worker. An upsert creates a document if its ID is new, or updates it if the ID already exists.

~~~python
await container.upsert_item(
    document,
    response_hook=response_hook,
)
~~~

### 7 Capture results and RU charges

Cosmos returns the request charge in x-ms-request-charge.

~~~python
# success
(True, 3.5, None)

# failure
(False, 3.5, "RuntimeError: HTTP 429: throttled")
~~~

The writer retains up to five representative error messages per batch.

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

If failed is greater than zero, the writer raises CosmosWriteError with the aggregate metrics.

~~~python
if metrics.failed:
    raise CosmosWriteError(
        f"Cosmos upload failed for {metrics.failed} "
        f"of {metrics.attempted} documents",
        metrics,
    )
~~~

### 10 Commit the watermark only after success

Lane 1 commits max_source_watermark only after the writer returns successfully.

~~~python
metrics = CosmosWriter(settings.cosmos).write(documents)

if metrics.attempted and metrics.max_source_watermark is not None:
    watermark_store.commit(
        previous_value=current_watermark,
        new_value=metrics.max_source_watermark,
        run_id=run_id,
    )
~~~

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
 S->>W: Send partition of JSON documents
 W->>C: Create async client
 loop Each batch and wave
   W->>C: Upsert documents concurrently
   C-->>W: Result plus RU charge
 end
 W-->>S: Return batch metrics
 S-->>D: Aggregate metrics
 alt All writes succeed
   D->>U: Commit maximum watermark
   D->>D: Record SUCCEEDED audit
 else Any write fails
   D->>D: Record FAILED audit
   D->>D: Keep previous watermark
 end
~~~

## Common cases

| Case | Writer result | Watermark |
|---|---|---|
| 500 documents all succeed | 500 succeeded; metrics returned | Advances |
| 497 succeed and 3 fail | Raises CosmosWriteError | Stays unchanged |
| No source rows | Zero attempted; no error | Does not advance; audit is NO_DATA |
| Malformed JSON | Raises ValueError | Does not advance |
| Rerun after partial failure | Successful upserts repeat safely | Failed source window is extracted again |

## Scaling and configuration

| Setting | Default | Purpose |
|---|---:|---|
| cosmos_write_partitions | 64 | Distributed Spark parallelism |
| cosmos_max_concurrency | 32 | Simultaneous requests per worker |
| cosmos_operation_buffer | 128 | Documents scheduled in one async wave |
| cosmos_retry_total | 9 | Azure SDK retry allowance |

Approximate aggregate concurrency:

~~~text
active Spark workers × max_concurrency per worker
~~~

For example, 8 active workers and concurrency 32 produce approximately 256 concurrent requests. Increasing concurrency can improve throughput but also increases throttling risk.

## Retry and consistency behavior

The Azure SDK retries transient failures such as throttling. If a request still fails, the writer records it as failed.

The writer uses idempotent upserts:

~~~text
Same VRM + same container
          |
          v
Update the existing document, not a duplicate
~~~

This is pipeline-level atomicity, not one Cosmos transaction across all records. Some documents can be written before another fails; the unchanged watermark lets the next run replay the source window safely.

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

