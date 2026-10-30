# Delta ingestion deployment

`deploy_delta_ingestion.sh` deploys the Delta ingestion Asset Bundle to a selected Databricks workspace.

The script is intended for an Azure DevOps pipeline using Databricks Azure DevOps OIDC authentication. It validates the local project and bundle, ensures the Cosmos secret is available, and deploys the job with its schedule paused.

The script does not run the job or activate its schedule.

## Prerequisites

Run the script from the repository root.

The build agent must have these commands installed:

```text
az
databricks
jq
python
```

The active Python environment must contain the project development dependencies:

```bash
python -m pip install -e '.[dev]'
```

This provides the `build` and `ruff` packages used by the script.

The Databricks CLI must support the authentication method configured for the pipeline:

```text
DATABRICKS_AUTH_TYPE=azure-devops-oidc
```

## Federated Databricks authentication

The pipeline must provide these variables to the script:

```text
DATABRICKS_AUTH_TYPE
DATABRICKS_HOST
DATABRICKS_CLIENT_ID
SYSTEM_ACCESSTOKEN
```

Example values:

```bash
export DATABRICKS_AUTH_TYPE=azure-devops-oidc
export DATABRICKS_HOST=https://<workspace-url>
export DATABRICKS_CLIENT_ID=<service-principal-application-id>
export SYSTEM_ACCESSTOKEN="$SYSTEM_ACCESSTOKEN"
```

The service principal must be assigned to the target Databricks workspace and the Databricks federation policy must trust the Azure DevOps service connection or pipeline.

The script does not create an OAuth token itself. It passes the environment to the Databricks CLI, which performs the federation exchange when this command runs:

```bash
databricks current-user me
```

## Cosmos secret variables

The script checks whether the configured Databricks secret scope and key exist. If the key is missing, it retrieves a Cosmos connection string through Azure CLI and writes it to the Databricks-backed secret scope.

The pipeline must provide:

```text
COSMOS_CONNECTION_STRING_SECRET_SCOPE
COSMOS_CONNECTION_STRING_SECRET_KEY
COSMOS_ACCOUNT_NAME
COSMOS_RESOURCE_GROUP
```

Example:

```bash
export COSMOS_CONNECTION_STRING_SECRET_SCOPE=tpi-dev-cosmos
export COSMOS_CONNECTION_STRING_SECRET_KEY=tpi-dev-cosdb-key
export COSMOS_ACCOUNT_NAME=<cosmos-account-name>
export COSMOS_RESOURCE_GROUP=<resource-group-name>
```

The connection string is not printed. If the secret already exists, it is not replaced.

The deployment identity needs permission to:

- create a Databricks-backed secret scope when it does not exist;
- list the Cosmos account connection strings when the secret is missing;
- list Databricks secret scopes and keys;
- write the secret to the Databricks-backed scope when required.

If the scope does not exist, the script creates a Databricks-backed scope before checking or writing the secret. It does not create Azure Key Vault-backed scopes.

If the scope is Azure Key Vault-backed, the secret must be created or updated in Azure Key Vault. The Databricks secrets CLI cannot write the value directly to a Key Vault-backed scope.

## Azure DevOps example

The deployment step should expose the required variables explicitly:

```yaml
- bash: |
    ./deploy_delta_ingestion.sh dev
  displayName: Deploy DEV bundle
  env:
    DATABRICKS_AUTH_TYPE: azure-devops-oidc
    DATABRICKS_HOST: $(DATABRICKS_DEV_HOST)
    DATABRICKS_CLIENT_ID: $(DATABRICKS_DEV_CLIENT_ID)
    SYSTEM_ACCESSTOKEN: $(System.AccessToken)
    COSMOS_CONNECTION_STRING_SECRET_SCOPE: $(DEV_COSMOS_CONNECTION_STRING_SECRET_SCOPE)
    COSMOS_CONNECTION_STRING_SECRET_KEY: $(DEV_COSMOS_CONNECTION_STRING_SECRET_KEY)
    COSMOS_ACCOUNT_NAME: $(COSMOS_DEV_COSMOS_ACCOUNT)
    COSMOS_RESOURCE_GROUP: $(COSMOS_DEV_COSMOS_RESOURCE_GROUP)
```

The pipeline must allow the task to access `System.AccessToken`. The Azure service connection used by the pipeline must also have sufficient Azure permission for the Cosmos connection-string lookup when the Databricks secret is missing.

## Running the script

Deploy to DEV:

```bash
./deploy_delta_ingestion.sh dev
```

Deploy to NONPROD:

```bash
./deploy_delta_ingestion.sh nonprod
```

Deploy to PROD:

```bash
./deploy_delta_ingestion.sh prod
```

The target values are loaded from `resources/targets/targets.yml`.

## Execution sequence

The script performs the following steps:

1. Validates the selected target.
2. Checks that `az`, `databricks`, `jq`, and `python` are installed.
3. Checks that pip, the Python build package, and Ruff are available.
4. Checks the Databricks federation and Cosmos secret variables.
5. Verifies that the configured Databricks host uses HTTPS.
6. Confirms the Databricks authentication host.
7. Verifies Databricks authentication with `databricks current-user me`.
8. Checks the configured secret scope and secret key.
9. Retrieves and stores the Cosmos connection string only if the key is missing.
10. Prevents an inherited schedule override from activating the job.
11. Runs `python -m pip check`.
12. Runs Ruff formatting and lint checks.
13. Validates the bundle in strict mode.
14. Deploys the bundle. The bundle builds the wheel using its artifact configuration.
15. Completes without starting the job or activating its schedule.

## Result

After a successful deployment:

- the serverless job is deployed or updated;
- the schedule remains paused;
- the job is not started;
- the Cosmos secret is available to the job if provisioning succeeded;
- schedule activation and job execution remain separate release or operational actions.
