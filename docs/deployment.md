# Deployment guide

## 1. Fill environment placeholders

Edit `resources/targets/dev.yml`, `test.yml`, and `prod.yml`.

Required values:

- `source_catalog` and `source_schema`: location of the source tables.
- `control_catalog` and `control_schema`: UC namespace for operational tables.
- `watermark_table_location`: authorized cloud URI dedicated to the watermark Delta table.
- `upload_audit_table_location`: separate authorized cloud URI for upload audit data.
- `cosmos_endpoint`, `cosmos_database`, and `cosmos_container`.
- `cosmos_secret_scope`: Databricks secret scope containing the Cosmos account key.

Override the default source table names when an environment differs.

## 2. Prepare platform dependencies

Before deployment, ensure:

- the source and control catalogs/schemas already exist;
- the job identity has `USE CATALOG`, `USE SCHEMA`, source `SELECT`, and control-table create/write
  permissions;
- both control-table URIs are governed by a UC external location and writable by the job identity;
- the secret scope contains the key named by `cosmos_key_secret`;
- serverless network connectivity permits HTTPS access to the Cosmos endpoint;
- the Cosmos container uses the normalized VRM/id field expected by the application as its
  partitioning strategy.

The application creates the two Delta tables, but it does not create catalogs, schemas, external
locations, the Cosmos account/database/container, or Databricks secrets.

## 3. Validate and deploy

Use Databricks CLI 0.218 or later with an authenticated profile:

```bash
python -m pytest
python -m build --wheel
databricks bundle validate --target dev
databricks bundle deploy --target dev
```

The wheel version in `pyproject.toml` must be incremented when code changes are deployed because
serverless environments cache custom packages.

The bundle currently targets serverless environment version 5. Change this only after confirming
the replacement environment supports Spark parameter markers and custom libraries in
`mapInPandas`.

## 4. Test Lane 1

Both schedules are paused. Run development manually first:

```bash
databricks bundle run --target dev lane1_publish
```

Confirm:

- both UC control tables exist at the configured external locations;
- the upload-audit table reports expected attempted/succeeded counts and request charge;
- the watermark row is written only after a successful upload;
- document shape and partition key match the API contract;
- Cosmos throttling and serverless duration are acceptable.

## 5. Initial-load tuning

Do not start the approximately 43-million-row initial load with untested production concurrency.
Use a representative lower environment and increase these settings gradually:

- `cosmos_write_partitions`;
- `cosmos_max_concurrency`;
- provisioned/autoscale Cosmos RU/s.

Observe HTTP 429 behaviour, request charge, completion time, and serverless cost. The SDK respects
Cosmos retry guidance, but sustained throttling means the aggregate concurrency is too high for
the available throughput.

## 6. Automation

The Lane 1 job includes a paused hourly schedule and can also be triggered externally. If ADF is
selected, it should trigger the deployed Databricks job rather than duplicate orchestration logic.
No ADF resources are included yet.
