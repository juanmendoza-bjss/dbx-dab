# Local deployment guide

This guide describes deployment from a developer workstation using `local_deployment.sh` and a Databricks CLI profile. It is separate from the Azure DevOps federated deployment documented in `docs/deploy_delta_ingestion.md`.

## Prerequisites

Run from the repository root. The local machine must have:

- `databricks` CLI;
- `az` (Azure CLI);
- `jq`;
- `python` with `pip`, `build`, `ruff`, and `pytest` installed.

The script uses a Databricks CLI profile. Authenticate and verify the profile before deploying:

```bash
databricks auth describe --profile DEFAULT --output json
```

The Azure CLI must also be authenticated with an identity that can retrieve Cosmos connection strings:

```bash
az login
az account show
```

## Secret configuration

The script selects default Databricks scope and secret names from the target:

| Target | Default scope | Default secret key |
|---|---|---|
| `dev` | `tpi-dev-cosmos` | `tpi-dev-cosdb-key` |
| `nonprod` | `tpi-nonprod-cosmos` | `tpi-nonprod-cosdb-key` |

Defaults can be overridden when required:

```bash
COSMOS_SECRET_SCOPE="my-scope" \
COSMOS_SECRET_KEY="my-key" \
./local_deployment.sh dev DEFAULT
```

The script checks whether the scope exists. If it is missing, it creates a Databricks-backed scope. It then checks the secret key. If the key is missing, both of these variables are required:

```bash
export COSMOS_ACCOUNT_NAME="<cosmos-account-name>"
export COSMOS_RESOURCE_GROUP="<cosmos-resource-group>"
```

The script retrieves the first Cosmos connection string through Azure CLI and writes it to the Databricks-backed scope without displaying the value. Existing secrets are not replaced.

The local deployment identity therefore needs permission to create scopes, list scopes and secrets, write secrets, and retrieve the Cosmos connection string. Key Vault-backed scopes are not created or populated by this script.

## Deploying

Use the target as the first argument and the Databricks profile as the second:

```bash
./local_deployment.sh dev DEFAULT
./local_deployment.sh nonprod DEFAULT
```

The profile can also be selected through environment variables:

```bash
export DATABRICKS_PROFILE_DEV="my-dev-profile"
./local_deployment.sh dev
```

The script currently supports `dev` and `nonprod`; it does not support `prod`.

## Execution sequence

The script:

1. Selects the target and Databricks profile.
2. Checks required commands and Python packages.
3. Verifies the Databricks profile.
4. Creates the Databricks-backed scope if necessary.
5. Creates the Cosmos secret if necessary.
6. Runs `python -m pip check`.
7. Validates the bundle in strict mode.
8. Deploys the selected target using the profile.

The bundle builds the wheel through its artifact configuration. The local script does not build a separate wheel and its Ruff, test, and manual wheel commands are currently disabled in the script.

The schedule remains paused after deployment.

## Optional local job run

By default, the job is not started. To run the approved job after deployment:

```bash
RUN_JOB=true ./local_deployment.sh dev DEFAULT
```

The script only permits the `serverless_lane1_publish` job key for this operation. Review the deployment and secret configuration before starting a run.

## Common failures

- Profile not found: pass the profile as the second argument or set `DATABRICKS_PROFILE` / `DATABRICKS_PROFILE_<TARGET>`.
- Scope creation failure: verify Databricks permission to create a Databricks-backed secret scope.
- Secret creation failure: verify Azure permission to retrieve Cosmos connection strings and Databricks permission to write secrets.
- Missing Cosmos account variables: set `COSMOS_ACCOUNT_NAME` and `COSMOS_RESOURCE_GROUP` when the secret does not already exist.
- Production target rejected: use the federated deployment script for `prod`; this local script supports only `dev` and `nonprod`.
