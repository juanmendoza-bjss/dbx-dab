# CI/CD Deployment Requirements

This document describes the requirements for running
[`deploy-cicd.sh`](./deploy-cicd.sh) in a CI/CD pipeline.

## Purpose

The script tests, configures, deploys, and verifies the bulk-loader Azure
Function App. Both functions are enabled after deployment:

- `ProcessMalwareScanResult`
- `ClientCsvBulkProcessing`

## Required tools

The pipeline agent must have the following tools installed and available on
`PATH`:

- Azure CLI (`az`)
- Azure Functions Core Tools (`func`)
- Python 3
- `pytest`

The Python dependencies listed in `requirements.txt` must be installed before
the script runs. The script uses the project virtual environment when it is
available at `.venv/bin/python`.

## Azure authentication

The pipeline must authenticate to Azure before executing the script. The
script does not run `az login` and is intended for non-interactive use.

Use one of the following approaches:

- An Azure DevOps Azure service connection.
- A GitHub Actions Azure login action using federated credentials.
- An Azure service principal or workload identity.

The authenticated identity must be connected to the correct subscription. For
example:

```bash
az account set --subscription "$AZURE_SUBSCRIPTION_ID"
```

## Azure permissions

The deployment identity needs permission to:

- Read the target Function App.
- Update Function App application settings.
- Publish Function App code.
- List deployed functions for verification.

`Website Contributor` at the resource-group scope is normally sufficient for
these Function App operations. A broader `Contributor` role also works, but
should only be used where justified.

The Function App's managed identity separately needs access to the storage
account used by the application:

- `Storage Blob Data Contributor`
- `Storage Queue Data Contributor`

These roles should be assigned at the storage-account scope. They are used by
the deployed application, not by the deployment script itself.

## Required pipeline variables

The following variables must be supplied by the pipeline. They should be
stored as environment-specific variables or variable-group values, not in the
repository.

```text
APP_NAME
RESOURCE_GROUP
BULK_LANDING_DIRECTORY
BULK_READ_DIRECTORY
BULK_QUEUE_NAME
BULK_QUEUE_STORAGE_CONNECTION_SETTING
BULK_STORAGE_ACCOUNT_URL
BULK_QUEUE_ACCOUNT_URL
INSURANCE_API_URL
INSURANCE_API_TIMEOUT_SECONDS
```

For the development environment, the values are expected to be equivalent to:

```text
APP_NAME=tpi-dev-fun-insurancecheck-bulk
RESOURCE_GROUP=mib-dev-uks-tpis-rg
BULK_LANDING_DIRECTORY=inbound
BULK_READ_DIRECTORY=outbound
BULK_QUEUE_NAME=tpi-dev-bulk-loader-que
BULK_QUEUE_STORAGE_CONNECTION_SETTING=AzureWebJobsStorage
BULK_STORAGE_ACCOUNT_URL=https://tpidevsa.blob.core.windows.net
BULK_QUEUE_ACCOUNT_URL=https://tpidevsa.queue.core.windows.net
INSURANCE_API_TIMEOUT_SECONDS=30
```

The actual `INSURANCE_API_URL` must be supplied securely for each environment.

Each client has its own Blob Storage container. The client container is
derived from the malware-scan Blob URI, so no global storage-container setting
is required.

## Storage configuration

The queue-trigger binding still uses the application-setting name held in
`BULK_QUEUE_STORAGE_CONNECTION_SETTING`, normally:

```text
BULK_QUEUE_STORAGE_CONNECTION_SETTING=AzureWebJobsStorage
```

Therefore, `AzureWebJobsStorage` must already be configured on the Function
App, or the pipeline must provide an `AZURE_WEBJOBS_STORAGE` secret variable.

The Blob and Queue SDK clients use passwordless authentication through
`DefaultAzureCredential`. The deployment script sets:

```text
BULK_USE_AZURE_CLI_CREDENTIAL=false
```

This ensures the deployed application uses the Function App's managed
identity rather than a developer's Azure CLI identity.

Do not add `FUNCTIONS_WORKER_RUNTIME` to the app-settings deployment list. The
target is a Flex Consumption Function App, where that setting is managed by
the platform and is rejected as a custom application setting.

## Pipeline execution order

The pipeline should perform these steps:

1. Check out the repository.
2. Authenticate to Azure.
3. Select the intended Azure subscription.
4. Install Python dependencies from `requirements.txt`.
5. Export the required deployment variables.
6. Run `deploy-cicd.sh`.
7. Publish the pipeline result only if deployment verification succeeds.

The script itself then:

1. Validates required variables and tools.
2. Checks that the target Function App exists.
3. Runs the unit tests.
4. Checks Python syntax.
5. Updates application settings.
6. Publishes the Function App with remote build.
7. Verifies that both functions are present.

## Example invocation

```bash
export APP_NAME="tpi-dev-fun-insurancecheck-bulk"
export RESOURCE_GROUP="mib-dev-uks-tpis-rg"
export BULK_LANDING_DIRECTORY="inbound"
export BULK_READ_DIRECTORY="outbound"
export BULK_QUEUE_NAME="tpi-dev-bulk-loader-que"
export BULK_QUEUE_STORAGE_CONNECTION_SETTING="AzureWebJobsStorage"
export BULK_STORAGE_ACCOUNT_URL="https://tpidevsa.blob.core.windows.net"
export BULK_QUEUE_ACCOUNT_URL="https://tpidevsa.queue.core.windows.net"
export INSURANCE_API_URL="${INSURANCE_API_URL_FROM_SECRET_STORE}"
export INSURANCE_API_TIMEOUT_SECONDS="30"

./bulk_loader/deploy-cicd.sh
```

## Secret handling

Do not commit any of the following to source control:

- Storage connection strings.
- Insurance API credentials or URLs containing secrets.
- Service-principal client secrets.
- Azure access tokens.
- Production environment values.

Prefer the CI/CD platform's secret store, workload identity, or Azure Key
Vault integration. The deployment script only adds `AzureWebJobsStorage` when
the optional `AZURE_WEBJOBS_STORAGE` variable is supplied; otherwise the
existing Function App setting is preserved.

## Expected result

A successful run ends with both functions listed by Azure:

```text
ProcessMalwareScanResult
ClientCsvBulkProcessing
```

The script exits with a non-zero status if tests fail, the Function App cannot
be accessed, deployment fails, or either function is missing after deployment.
