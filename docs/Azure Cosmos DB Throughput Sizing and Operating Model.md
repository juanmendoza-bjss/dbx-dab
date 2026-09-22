# Azure Cosmos DB Container Engineering Handover

This document records the configuration and operating rules that the client data team needs to run the Cosmos DB container used by the MIB Insurance Lookup Service.

## 1. Current container contract

| Setting | Current decision |
| --- | --- |
| API | Azure Cosmos DB for NoSQL |
| Container | `tpi-latest-vehicle-policies` |
| Partition key | `/vrm` |
| Throughput model | Dedicated provisioned throughput |
| Initial-load throughput | Manual `100,000 RU/s` |
| Delta Ingestion process baseline | Dedicated autoscale, maximum `10,000 RU/s` |
| Recovery/Reconciliation process | Temporary increase, subject to readiness and the verified capacity ceiling |
| Regions | Size and cost assumptions are based on one write region |

The container currently uses a single-level `/vrm` partition key.

Partition-key definitions cannot be changed in place. A future change requires a new container and a controlled data migration.

## 2. Document contract

Each item must contain these top-level properties:

```json
{
  "id": "vrm-value+safe-policy-number",
  "vrm": "vrm-value",
  "policy_nbr": "original-policy-number",
  "datasetVersion": "2026-09-04T16:11:09.167000+00:00",
  "payload": {}
}
```

Rules:

- `vrm` is the partition-key value. It must be present, non-null, and consistent for every write.
- `id` must be unique for each VRM and policy combination. VRM alone is not sufficient because one VRM can have multiple policies.
- Illegal Cosmos DB ID characters (`/`, `\`, `?`, `#`) must be replaced or escaped when constructing `id`.
- ID sanitisation must not change the stored top-level `vrm` or `policy_nbr` values.
- Upserts must use the same deterministic ID and the same `/vrm` value on every retry.
- A VRM-only API lookup is aligned with this partition-key design. A lookup for a specific policy should filter by both `vrm` and `policy_nbr`.

Example:

```text
id:             AB12CDE-POLICY001
partition key:  AB12CDE
```

The concatenated ID is not the partition key.

## 3. Indexing policy

The current policy is:

```json
{
  "indexingMode": "consistent",
  "automatic": true,
  "includedPaths": [
    { "path": "/*" }
  ],
  "excludedPaths": [
    { "path": "/payload/*" },
    { "path": "/\"_etag\"/?" }
  ],
  "fullTextIndexes": []
}
```

Operational meaning:

- Properties outside `payload` are automatically indexed, including `id`, `vrm`, `policy_nbr`, and `datasetVersion`.
- The large nested `payload` is excluded to reduce write RU and index storage.
- `_etag` is excluded because it is not part of the application query contract.
- No composite, spatial, vector, or full-text indexes are currently configured.

### `datasetVersion` guidance

Keeping `datasetVersion` indexed is useful if Recovery/Reconciliation process tooling queries documents by ingestion run or uses that field for filtering. It is not a replacement for the partition key and is usually low-cardinality because many documents from one run share the same value.

If no production query filters or sorts by `datasetVersion`, excluding it could reduce indexing work. Make that decision through a representative benchmark before the initial load; changing indexing after tens of millions of items exist consumes capacity and changes RU behaviour.

## 4. Throughput configuration

### Initial load

Workload assumption:

```text
Documents:              43,000,000
Measured average size:  1,196.93 bytes
Measured write charge:  23.15 RU/document
Estimated total charge: 43,000,000 × 23.15 ≈ 995 million RU
```

Use dedicated manual `100,000 RU/s` before starting the load. Provision it in advance and wait for capacity readiness. Do not rely on scaling from the normal operating level when the job starts; a scale operation that requires physical-partition changes can take several hours.

Planning estimate at 70% effective utilisation:

| Provisioned throughput | Estimated duration | Use |
| ---: | ---: | --- |
| 10,000 RU/s | 39.6 hours | Too slow for the initial load |
| 50,000 RU/s | 7.9 hours | Possible cost-saving alternative |
| 100,000 RU/s | About 4 hours | Recommended initial setting |
| 250,000 RU/s | About 1.6 hours | Faster, higher cost |
| 500,000 RU/s | About 47 minutes | Only if the client can sustain the write rate |

These are planning estimates, not guarantees. Spark worker capacity, concurrency, serialization, indexing, retries, and source extraction can become the bottleneck before Cosmos reaches its RU limit.

### Delta Ingestion process

The hourly workload is approximately 100,000 inserts or upserts.

Using the measured charge:

```text
100,000 × 23.15 RU ≈ 2.315 million RU per run
Average over one hour ≈ 643 RU/s
```

Use dedicated autoscale with a maximum of `10,000 RU/s`. This provides burst capacity while reducing the cost during quiet periods. The autoscale maximum is a ceiling; it does not mean the job starts every run at 10,000 RU/s.

### Recovery/Reconciliation process

Recovery/Reconciliation process is not implemented in the current codebase. When implemented, it should:

- Run outside peak API traffic where possible.
- Request temporary capacity before the recovery window.
- Wait for the throughput change to become ready.
- Start only after the controller confirms active capacity.
- Restore the Delta Ingestion process baseline after validation.
- Keep an audit record of requested, active, and restored throughput.

## 5. OpenTofu and operational ownership

OpenTofu should own the durable container configuration:

- Cosmos account and database.
- Container name.
- `/vrm` partition key.
- Indexing policy.
- Diagnostics and monitoring configuration.
- Intended steady-state throughput.

The operational controller should own temporary throughput exceptions only:

```text
OpenTofu baseline
        ↓
Controller requests temporary scale
        ↓
Controller waits for readiness
        ↓
Databricks starts workload
        ↓
Controller restores baseline
```

The controller must enforce an allow-list of throughput values, upper and lower bounds, managed identity access, workload ownership, timeout handling, and an audit log. OpenTofu state and controller state must have an agreed drift policy so a routine deployment does not unexpectedly undo an active recovery scale-up.

## 6. Ingestion controls

The current writer uses Spark repartitioning, `mapInPandas`, asynchronous Cosmos upserts, bounded concurrency, wave buffering, SDK retries, and request-charge capture.

Recommended starting controls for the initial load:

- 16–32 Spark write partitions.
- 8–16 concurrent requests per worker.
- 64–256 documents per asynchronous wave.
- SDK retry configuration retained, but monitored rather than treated as extra capacity.
- Input distributed by VRM so writes are not concentrated on a small set of partition-key values.

Tune these values using a representative load test. Increasing Cosmos RU/s does not help if Spark, network, serialization, or client concurrency is the bottleneck.

## 7. Monitoring and acceptance checks

Monitor the following for every significant run:

| Area | Required evidence |
| --- | --- |
| Throughput | Provisioned RU/s, autoscale maximum, actual RU use |
| Throttling | 429 count, retry-after values, retry count |
| Partitioning | Normalized RU by `PartitionKeyRangeId`, range count, hot ranges |
| Write efficiency | RU/document for inserts and upserts, item size percentiles |
| Pipeline | Attempted, succeeded, failed, duration, watermark |
| Data quality | Missing VRMs, duplicate VRM/policy IDs, sample lookups |
| Capacity changes | Requested value, active value, readiness time, restored value |

Treat the following as failure conditions requiring investigation:

- Any document missing a valid top-level `vrm`.
- A partition-key mismatch error.
- Sustained 429s after retries.
- A non-zero failed-write count.
- A watermark advancing when writes did not all succeed.
- Duplicate IDs for different VRM/policy records.

## 8. Initial-load failure procedure

If the initial load fails:

1. Stop new writes and preserve the failure metrics and application logs.
2. Keep the elevated throughput if an immediate retry is planned.
3. Identify whether the failure is data quality, partition-key mismatch, throttling, or client capacity.
4. Verify a failed document’s `id`, top-level `vrm`, `policy_nbr`, and generated JSON.
5. Retry using deterministic upserts after the cause is corrected.
6. Reconcile source records, successful writes, failed writes, and the Cosmos item count.
7. Scale down only after the load and validation checks have completed.

Because upserts may be retried safely only when the ID and partition key are stable, do not change ID construction between attempts without a migration plan.

## 9. Official references

- [Partitioning and horizontal scaling](https://learn.microsoft.com/en-us/azure/cosmos-db/partitioning-overview)
- [Hierarchical partition keys](https://learn.microsoft.com/en-us/azure/cosmos-db/hierarchical-partition-keys)
- [Indexing overview](https://learn.microsoft.com/en-us/azure/cosmos-db/index-overview)
- [Scaling provisioned throughput best practices](https://learn.microsoft.com/en-us/azure/cosmos-db/scaling-provisioned-throughput-best-practices)
- [Changing a container partition key](https://learn.microsoft.com/en-us/azure/cosmos-db/change-partition-key)
- [Troubleshoot request rate too large errors](https://learn.microsoft.com/en-us/azure/cosmos-db/troubleshoot-request-rate-too-large)
