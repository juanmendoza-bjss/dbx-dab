# Architecture

## Runtime flow

The Asset Bundle builds `insurance-etl` as a wheel and installs it into a shared serverless job
environment. Notebook files contain only widget handling and calls into that installed package.

Lane 1 runs as two tasks:

1. `ensure_control_tables` creates the external Unity Catalog watermark and upload-audit tables
   when they do not exist.
2. `publish_incremental` reads the latest successful watermark, executes the SELECT, maps rows to
   Cosmos documents, upserts them, records metrics, and commits the new watermark.

The publish step is intentionally atomic. If any Cosmos upsert fails, the audit table receives a
failed event and the watermark is not advanced. A rerun can safely repeat successful documents
because the writer uses idempotent upserts.

## Secure SQL parameters

The SQL is packaged inside the wheel. Values are passed through `spark.sql(..., args=...)`:

- `:watermark_value` is a typed value marker.
- catalog, schema, and table values are combined inside `IDENTIFIER(...)`.

No runtime value is inserted through Python string replacement.

## Cosmos scaling model

Documents stay distributed in Spark. `mapInPandas` processes Spark partitions on serverless
workers; each worker creates one async Cosmos client and applies bounded concurrency. Only batch
metrics return to the driver.

The three main tuning controls are:

- `cosmos_write_partitions`: distributed Spark parallelism;
- `cosmos_max_concurrency`: simultaneous requests per worker;
- `cosmos_operation_buffer`: maximum scheduled operations per async wave.

Start conservatively. The aggregate request rate is roughly the number of active Spark workers
multiplied by per-worker concurrency, and Cosmos will throttle writes that exceed available RU/s.

## Lane 2

Lane 2 will reuse configuration, SQL execution conventions, Cosmos document mapping, Cosmos
writing, UC audit storage, and metrics. Its recovery-window extraction and source-versus-Cosmos
comparison are intentionally not invented before their rules are agreed. The deployed job is a
paused status scaffold.
