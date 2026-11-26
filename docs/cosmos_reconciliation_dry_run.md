# Cosmos reconciliation dry run

This workflow validates the historical missing-record selection and contains an optional second
stage for uploading identified documents to Cosmos. It uses
`prod_bronze.tpi_landing.histload_20261120_notloaded` as the authoritative hash list and executes
the packaged source SQL with `watermark_value = NULL`.

The dry run deliberately uses two identities:

- `historical_document_id`: the ID used when the source hashes were created. The original VRM is
  not sanitized before hashing; the existing policy-number sanitation remains applied.
- `hash_id`: lowercase MD5 of `historical_document_id`.

Stage 1 does not build upload JSON and does not call Cosmos. It writes only:

- `cosmos_reconciliation_dry_run_results`: one result row per selected hash, including its
  document status.

All counts and the per-document statuses are emitted to the notebook log; no metrics table is
created.

Each result row receives a `document_status`:

- `IDENTIFIED`: one source document matched the hash;
- `DUPLICATE_HASH`: the hash matched more than one source row;
- `NOT_FOUND_IN_SOURCE`: the hash was not found in the extracted source.

Stage 2 processes `IDENTIFIED` rows and retries rows previously marked `UPLOAD_FAILED`. It builds
the full document using the existing contract, sanitizes the VRM only for the Cosmos write ID,
performs bounded asynchronous upserts, retries transient errors, and changes each result to
`UPLOADED` or `UPLOAD_FAILED`.

The notebook logs aggregate counts for these statuses but does not assign one global status to the
whole process.

The workflow processes every distinct hash present in the selection table. It does not wait for or
require a predetermined count.

## Deployment and execution

Build and deploy the bundle to the intended workspace and target. Deployment does not run the
job. Start the manually-created `*-insurance-cosmos-reconciliation-dry-run` job. The notebook
generates a unique `run_id` for the execution.

The one-off PROD notebook uses these hardcoded tables:

```text
prod_bronze.tpi_landing.histload_20261120_notloaded
prod_bronze.tpi_landing.cosmos_reconciliation_dry_run_results
```

To run only Stage 1, comment the complete Stage 2 cell in the notebook. To enable the upload,
leave that cell active and make sure the Service Credential and Cosmos parameters are configured.
The workflow does not advance the operational watermark and does not alter the hourly or
historical publisher.
