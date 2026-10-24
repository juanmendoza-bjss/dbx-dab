# Azure Cosmos DB Container Guide

This document records the configuration and operating rules that the engineers need to run the Cosmos DB container used by the MIB Insurance Lookup Service.


## 1. Current container contract

| Setting | Current decision |
| --- | --- |
| API | Azure Cosmos DB for NoSQL |
| Container | `tpi-latest-vehicle-policies` |
| Partition key | `/vrm` |
| Throughput model | Dedicated provisioned throughput |
| Initial-load throughput | Manual `100,000 RU/s` |
| Delta Ingestion process baseline | Dedicated autoscale, maximum `10,000 RU/s` |
| Regions | Size and cost assumptions are based on one write region |


## 2. Document contract

Each item must contain these top-level properties:

```json
{
  "id": "vrm + sanitised-policy_nbr",
  "vrm": "vrm",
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
id:             AB12CDE-POLICY-001
partition key:  AB12CDE
policy number:  POLICY#001
```

The concatenated ID is not the partition key.


## 3. Throughput configuration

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

These are planning estimates, not guarantees.


### Delta Ingestion process

The hourly workload is approximately 100,000 inserts or upserts.

Using the measured charge:

```text
100,000 × 23.15 RU ≈ 2.315 million RU per run
Average over one hour ≈ 643 RU/s
```

Use dedicated autoscale with a maximum of `10,000 RU/s`. This provides burst capacity while reducing the cost during quiet periods. The autoscale maximum is a ceiling; it does not mean the job starts every run at 10,000 RU/s.


## 4. Indexing policy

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


## 5. OpenTofu and operational ownership

OpenTofu should own the durable container configuration:

- Create the container from scratch with non-hierarchical partition key /vrm and 100,000 RU/s manual dedicated capacity.
- Apply and record the production indexing policy before benchmarking.
- Wait for creation and capacity readiness; record PartitionKeyRangeIds and highest instantly available RU/s.
- Run a representative load test with scaled Spark workers and controlled concurrency.
- Run the 43-million-document load only after the client can sustain the planned rate. Plan around four hours at the measured RU cost.
- Validate counts, failures, RU, duration, sample lookups, and partition-level normalized RU.
- Transition to the steady-state baseline after acceptance.


## 6. Ingestion controls

The current writer uses Spark repartitioning, `mapInPandas`, asynchronous Cosmos upserts, bounded concurrency, wave buffering, SDK retries, and request-charge capture.

Recommended starting controls for the initial load:

- 16–32 Spark write partitions.
- 8–16 concurrent requests per worker.
- 64–256 documents per asynchronous wave.
- SDK retry configuration retained, but monitored rather than treated as extra capacity.
- Input distributed by VRM so writes are not concentrated on a small set of partition-key values.

Tune these values using a representative load test. Increasing Cosmos RU/s does not help if Spark, network, serialization, or client concurrency is the bottleneck.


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