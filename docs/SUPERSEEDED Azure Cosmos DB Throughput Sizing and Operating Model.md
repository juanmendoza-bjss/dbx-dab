# Azure Cosmos DB Capacity Sizing and Operating Model


Decision summary: create the production container from scratch with non-hierarchical partition key /vrm and 100,000 RU/s manual capacity for the initial load. After validation, use dedicated autoscale with a 10,000 RU/s maximum as the preferred steady-state baseline. Use a controlled operational scale-up for Recovery/Reconciliation process, bounded by the container’s verified highest instantly available RU/s.


Short action summary

- Create the new container with non-hierarchical partition key /vrm and 100,000 RU/s manual capacity before the initial load.
- Wait for Cosmos to finish preparing capacity and record the actual partition count and highest instantly available RU/s.
- Run the 43-million-document load and monitor RU use, throttling, Spark capacity, and failures.
- After validation, switch to dedicated autoscale with a 10,000 RU/s maximum for the Delta Ingestion process.
- If the initial load fails, stop new writes, keep high capacity if retrying soon, fix the cause, retry safely, and scale down only after the recovery decision.

## Executive summary


Delta Ingestion process publishes an hourly incremental delta and is optimized for freshness. The initial load is a separate migration event and should be engineered as such.


The strongest production design is to pre-provision the container before the initial load. This removes the dependency on a just-in-time scale-up that may require partition splits and take approximately four to six hours. The container can later be scaled down without removing the Cosmos partitions created during bootstrap.


| Decision | Recommendation | Reason |
| --- | --- | --- |
| Container | Dedicated container; non-hierarchical partition key /vrm | Predictable capacity and VRM point-lookup routing. |
| Initial load | 100,000 RU/s manual before ingestion | Approximately four hours under measured RU cost. |
| Delta Ingestion process baseline | 10,000 RU/s maximum dedicated autoscale | Handles bursts while reducing quiet-period cost. |
| Infrastructure | OpenTofu baseline; controller for temporary changes | Separates lifecycle from operations. |


## 1 Project context and workload


Delta Ingestion process reads a successful watermark, extracts new or changed records, applies the latest-valid policy rule, builds one current document per VRM-policy combination, upserts to Cosmos, records metrics, and advances the watermark only after all writes succeed.


The API contract expects the current insurance document to be retrievable by VRM. The data-flow diagram shows Cosmos DB as the serving data store for the API, web portal, and bulk-load service. This makes predictable point-write and point-read routing more important than broad analytical query performance.


The codebase implements Delta Ingestion process only. Its writer uses the Azure Cosmos Python SDK, asynchronous upserts, Spark repartitioning, bounded concurrency, SDK retries, and request-charge metrics. Cosmos account, database, container, indexing policy, and capacity are external platform responsibilities.


## 2 Evidence and assumptions


The most valuable sizing evidence is the supplied successful run: 831 attempted documents, 831 successes, zero failures, 19,235.46 RU total request charge, and 35.249 seconds elapsed. This gives an observed write charge of approximately 23.15 RU/document and an observed application rate of approximately 23.6 documents/second.


| Parameter | Value used | Status / implication |
| --- | --- | --- |
| Initial documents | 43,000,000 | Project assumption. |
| Hourly documents | 100,000 | Project assumption; inserts or upserts. |
| Average serialized item | 1,196.93 bytes | Measured over 795 items using compact UTF-8 JSON. |
| Initial raw item volume | 51.47 GB decimal | Calculated; excludes indexes and internal metadata. |
| Write charge | 23.15 RU/document | Observed; validate on a larger sample. |
| Planning utilization | 70% | Headroom for retries, skew, API traffic, and variance. |
| Regions | Single write region | Multi-region deployments change cost and capacity. |
| Indexing | Production policy unknown | Benchmark because it affects RU and storage. |


## 3 Container and partition-key design


The application document contains id, vrm, and policy_nbr; normalized VRM and policy number form the hierarchical key. Create the production container with non-hierarchical partition-key paths /vrm.


At 43 million documents averaging 1,196.93 bytes, raw JSON volume is approximately 51.47 GB, or 47.94 GiB. Storage alone therefore suggests at least two Cosmos partitions because a Cosmos partition supports up to 50 GB. With indexes, metadata, and growth, three to four is a prudent storage plan.


That is not the partition count required for the initial capacity. Each Cosmos partition supports up to 10,000 RU/s. A 100,000 RU/s target therefore requires approximately ten capacity-capable partitions. The container may intentionally have more Cosmos partitions than storage requires because the initial load is capacity-driven.


| Planning driver | Calculation | Result |
| --- | --- | --- |
| Raw data | 43,000,000 × 1,196.93 bytes | 51.47 GB raw JSON |
| Storage minimum | 51.47 ÷ 50 GB | At least 2 partitions |
| Practical storage plan | Indexes, metadata, growth | Approximately 3–4 |
| Initial capacity | 100,000 ÷ 10,000 | Approximately 10 |
| Recovery/Reconciliation process ceiling | 10 × 10,000 RU/s | Approximately 100,000 RU/s, verify |


Physical partitions are service-managed. Verify the actual count using distinct PartitionKeyRangeId values and record highest instantly available RU/s. A high-cardinality /vrm key should distribute storage and requests well, but unusually hot VRMs can still cause partition-level throttling.


### 3.1 What the new hierarchical key changes


The data review found that one VRM can have more than one policy. The container must therefore use a hierarchical key made of /vrm followed by /policy_nbr. Each policy is a separate logical item under its VRM.


The current document shape must also change. VRM alone can no longer be the item id, because two policies for the same VRM would overwrite one another. Use a unique id such as normalized_vrm|normalized_policy_number, and place policy_nbr at the top level as well as in the payload if the API needs it there.


A query containing only VRM can be routed to the relevant VRM prefix. A query containing both VRM and policy number is more specific and can target one logical partition. A query containing only policy number is not aligned with the hierarchy and may scan broadly. Microsoft recommends including leading key values in prefix queries.


| Document field | Purpose |
| --- | --- |
| vrm | First level of the non-hierarchical partition key and VRM lookup value |
| policy_nbr | Second level of the non-hierarchical partition key and policy identity |
| id | Unique item identity; should include both VRM and policy number |
| datasetVersion | Version of the ingestion run; index only if Cosmos queries use it |


## 4 Capacity calculations


The measured charge gives an estimated initial RU demand of 43,000,000 × 23.15 = approximately 995,450,000 RU. The table below assumes 70% effective utilization and is a planning model, not a service guarantee.


| Provisioned RU/s | Usable RU/s | Estimated writes/s | Estimated time for 43m |
| --- | --- | --- | --- |
| 10,000 | 7,000 | 302 | 39.6 hours |
| 50,000 | 35,000 | 1,512 | 7.9 hours |
| 100,000 | 70,000 | 3,024 | 4.0 hours |
| 250,000 | 175,000 | 7,559 | 1.6 hours |
| 500,000 | 350,000 | 15,119 | 47 minutes |


At 100,000 RU/s, the theoretical duration is approximately 2.77 hours; approximately four hours is a practical estimate including Spark startup, extraction, serialization, network, indexing, variance, and retries. The last observed run produced only 23.6 documents/second, which would take roughly 21 days for 43 million documents if the client path were not scaled out. Increasing Cosmos RU/s alone will not solve that bottleneck.


For 100,000 hourly documents, the measured estimate is approximately 2,315,000 RU per run. Spread over an hour this is approximately 643 RU/s; with 30% headroom, approximately 919 RU/s. A 10,000 RU/s autoscale maximum is therefore a burst and safety choice, not the arithmetic minimum.


## 5 Capacity options and decision


Provisioned capacity can be manual or autoscale, at dedicated container level or shared database level. Dedicated container capacity is recommended for this serving workload because it provides predictable capacity and isolates it from other containers.


| Option | Advantages | Limitations | Suitability |
| --- | --- | --- | --- |
| Manual 100,000 bootstrap | Predictable initial capacity; prepared layout | Costs more while active; must reduce | Recommended initial load |
| Manual 2,000–5,000 steady state | Low predictable baseline | No automatic burst | Valid cost-first alternative |
| Autoscale max 10,000 | Burst handling; lower quiet-period cost | Maximum is a ceiling | Recommended long-term baseline |
| Autoscale 25,000–100,000 | Recovery/Reconciliation process burst capacity | Higher cost floor | Temporary or frequent recovery |
| Shared database | Pooling | No guaranteed share; noisy neighbour | Not recommended |


Exact cost depends on region, API, regions, storage, indexing, and Azure pricing. The relative pattern is stable: high manual capacity costs continuously while provisioned; a high autoscale maximum raises the possible and minimum operating levels.


### 5.1 Recommended indexing policy


Indexing is Cosmos DB’s search catalogue. It can make filters and sorting faster, but every indexed field adds work and storage when documents are inserted or updated. Because this container will hold tens of millions of documents, the policy should support real queries rather than index every nested property automatically.


Recommended starting policy: keep /id, /vrm, and /policy_nbr indexed. Keep /datasetVersion indexed only if the Recovery/Reconciliation process or operational tooling will filter or sort by that field. Exclude the large nested payload unless the API or recovery queries directly filter on payload fields.


The datasetVersion caveat is important: many documents from one ingestion run may share the same value, so it is not a high-cardinality field and is not a replacement for a partition key. It is useful for version-based recovery queries, but unnecessary for a point lookup by VRM and policy number. Benchmark both policies with the real query patterns before the full load.


Do not add composite, spatial, or vector indexes unless a confirmed query needs them. The production indexing policy must be selected before the initial load because changing it after 43 million documents exist can consume capacity and alter the measured RU per document.


## 6 Dynamic scaling operating model


Do not scale from 10,000 to 100,000 RU/s at the moment a bulk job starts. If the request exceeds the current physical layout, Cosmos may split partitions and take approximately four to six hours. The controller must be a readiness-aware state machine.


Request scale → poll readiness → verify active capacity and highest instantly available RU/s → start workload → validate → restore baseline


OpenTofu should define the account, database, container, partition key, indexing policy, diagnostics, and intended steady state. A narrowly scoped controller should own temporary scale exceptions. Define drift behaviour so the next OpenTofu apply does not unexpectedly undo or preserve an operational exception.


| Component | Owns | Safeguards |
| --- | --- | --- |
| OpenTofu | Lifecycle and steady-state intent | Bootstrap and steady-state variables; documented transition. |
| Controller | Temporary scale changes | Managed identity; allow-list; bounds; audit log. |
| Databricks | Data workload | Call controller; wait for ready state. |
| Monitoring | Actual capacity and evidence | RU, 429s, ranges, latency, duration. |


## 7 Phased implementation plan


### 7.1 Bootstrap and initial load

- Create the container from scratch with non-hierarchical partition key /vrm and 100,000 RU/s manual dedicated capacity.
- Apply and record the production indexing policy before benchmarking.
- Wait for creation and capacity readiness; record PartitionKeyRangeIds and highest instantly available RU/s.
- Run a representative load test with scaled Spark workers and controlled concurrency.
- Run the 43-million-document load only after the client can sustain the planned rate. Plan around four hours at the measured RU cost.
- Validate counts, failures, RU, duration, sample lookups, and partition-level normalized RU.
- Transition to the steady-state baseline after acceptance.

### 7.2 Delta Ingestion process


Use dedicated autoscale with a 10,000 RU/s maximum. The arithmetic demand is low if the run is spread over the hour, while the maximum accommodates burst execution, API activity, retries, and variance. Keep the existing safe to repeat without creating duplicates upsert and watermark commit rule.


### 7.3 Recovery/Reconciliation process


Schedule recovery away from peak API traffic. Temporarily increase capacity in advance when its window is large. If the requested level is at or below verified highest instantly available RU/s, no new partition split should be required; hot ranges and competing traffic can still cause 429s. A request above the instant ceiling must be planned hours ahead.


## 8 Bulk-ingestion engineering guidance


The writer uses Spark repartitioning, mapInPandas, one asynchronous client per worker, an asyncio semaphore, wave buffering, individual upserts, retry_total=9, and request-charge capture. Development is four Spark partitions, four concurrent requests per worker, and a 16-document wave; defaults are 64, 32, and 128. These are client-side controls, not RU/s.

- Start the initial load with 16–32 Spark partitions and 8–16 concurrent requests per worker; benchmark before approaching defaults.
- Use 64–256 documents per async wave initially, then tune for worker memory and request rate.
- Retain SDK retry_total=9 as a baseline; retries do not add capacity.
- Capture request charge, latency, status, retry counts, and partition normalized RU.
- Pass the full hierarchical key, using the document’s vrm and policy_nbr values.
- Distribute input by VRM and policy number so each interval exercises many logical and Cosmos partitions.
- Audit malformed documents and document-scoped failures; do not silently discard them.

## 9 Monitoring and acceptance criteria


| Area | Metrics / checks | Interpretation |
| --- | --- | --- |
| Capacity | Provisioned/autoscale and actual RU/s | Configured versus used capacity. |
| Throttling | 429 count, percentage, retry-after | Capacity, hot key, or client-rate issue. |
| Partitions | Normalized RU by PartitionKeyRangeId; range count | Layout and hot-range detection. |
| Efficiency | RU/document by insert/upsert; p95/p99 size | Updates sizing model. |
| Pipeline | Attempted/succeeded/failed; duration; watermark | Publish and recovery correctness. |
| Platform | Worker CPU, network, task and serialization time | Client-side bottleneck. |
| Data quality | Counts, duplicate VRMs, sample lookups | Serving contract validation. |


Use 429s diagnostically. First determine whether normalized RU is high globally, one Cosmos partition is hot, the client is issuing a concentrated burst, or API and recovery workloads overlap. Modest retried 429s can be acceptable if latency remains within target; sustained throttling requires action.


## 10 Risks and mitigations


| Risk | Impact | Mitigation |
| --- | --- | --- |
| Sample not representative | Higher RU or storage | Measure p95/p99/max and retain headroom. |
| Scale triggers split | Load runs below target | Pre-provision; poll readiness; record instant maximum. |
| Databricks bottleneck | RU increase does not reduce duration | Scale workers/concurrency; profile extraction/network. |
| Hot VRM range | 429s despite total RU | Check ranges; validate normalization. |
| IaC/controller drift | Wrong or persistent capacity | Define ownership; restore and audit. |
| Lane overlap | API latency and longer loads | Schedule recovery; bound concurrency. |
| Index policy change | RU/storage changes | Version policy and benchmark. |


## 11 Final recommendation and client decisions


Create the production container from scratch with non-hierarchical partition key /vrm and 100,000 RU/s manual dedicated capacity. Provision it before ingestion. This provides an approximately four-hour planning estimate at 23.15 RU/document and establishes approximately ten capacity-capable Cosmos partitions, subject to service verification.


After acceptance, transition to dedicated autoscale with a 10,000 RU/s maximum. This is the preferred long-term Delta Ingestion process baseline. The best alternative is dedicated manual capacity of approximately 2,000–5,000 RU/s where the schedule is predictable and fixed cost is preferred.


Recovery/Reconciliation process should use readiness-aware temporary scaling. The physical layout created for the 100,000 RU/s bootstrap should allow later increases up to the verified highest instantly available RU/s without new partition expansion. This is a capacity envelope, not a guarantee against hot-key or competing-workload throttling.


| Production state | Configuration | Owner |
| --- | --- | --- |
| Bootstrap | Dedicated manual 100,000 RU/s; /vrm | OpenTofu and runbook |
| Initial load | Same capacity; scaled Spark client | Databricks change window |
| Normal | Dedicated autoscale max 10,000 RU/s | OpenTofu baseline; controller exceptions |
| Recovery/Reconciliation process | Temporary increase within verified ceiling | Controller; restore baseline |


Finalize after a representative benchmark confirms insert and upsert RU/document, production indexing, achievable Spark rate, and the partition layout reported by Cosmos.


## 12 Official references

- Best practices for scaling provisioned throughput: https://learn.microsoft.com/en-us/azure/cosmos-db/scaling-provisioned-throughput-best-practices
- Provision throughput for containers and databases: https://learn.microsoft.com/en-us/azure/cosmos-db/set-throughput
- Provision throughput on a container: https://learn.microsoft.com/en-us/azure/cosmos-db/how-to-provision-container-throughput
- Partitioning and horizontal scaling: https://learn.microsoft.com/en-us/azure/cosmos-db/partitioning-overview
- Cosmos DB resource model: https://learn.microsoft.com/en-us/azure/cosmos-db/resource-model
- Python SDK performance tips: https://learn.microsoft.com/en-us/azure/cosmos-db/performance-tips-python-sdk
- Troubleshoot 429 exceptions: https://learn.microsoft.com/en-us/azure/cosmos-db/troubleshoot-request-rate-too-large
- Monitor normalized RU/s: https://learn.microsoft.com/en-us/azure/cosmos-db/monitor-normalized-request-units
- Python SDK overview: https://learn.microsoft.com/en-us/python/api/overview/azure/cosmos-readme?view=azure-python
- non-Hierarchical partition keys: https://learn.microsoft.com/en-us/azure/cosmos-db/hierarchical-partition-keys
- Indexing overview: https://learn.microsoft.com/en-us/azure/cosmos-db/index-overview

Source materials reviewed: Two-Lane approach to Extract Process.docx; APIContract_v1.0.docx; DataReview_v1.0.docx; TargetPlatformArchitecture_v1.1.docx.
