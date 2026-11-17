#!/usr/bin/env bash

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"
pwd
ls -la

TARGET="${1:-}"

if [[ -z "$TARGET" ]]; then
  echo "Usage: $0 <dev|nonprod|prod>" >&2
  exit 2
fi

case "$TARGET" ind
  dev|nonprod|prod)
    ;;
  *)
    echo "Invalid target: $TARGET" >&2
    exit 2
    ;;
esac

for command_name in az databricks jq python; do
  if ! command -v "$command_name" >/dev/null 2>&1; then
    echo "$command_name is required." >&2
    exit 1
  fi
done

python -m pip --version >/dev/null 2>&1 || {
  echo "Python pip is required." >&2
  exit 1
}

python -m build --version >/dev/null 2>&1 || {
  echo "The Python build module is required." >&2
  exit 1
}

python -m ruff --version >/dev/null 2>&1 || {
  echo "The Python Ruff package is required." >&2
  exit 1
}

for variable_name in DATABRICKS_AUTH_TYPE DATABRICKS_HOST DATABRICKS_CLIENT_ID SYSTEM_ACCESSTOKEN; do
  if [[ -z "${!variable_name:-}" ]]; then
    echo "$variable_name is required for Databricks Azure DevOps OIDC authentication." >&2
    exit 1
  fi
done

for variable_name in \
  COSMOS_CONNECTION_STRING_SECRET_SCOPE \
  COSMOS_CONNECTION_STRING_SECRET_KEY \
  COSMOS_ACCOUNT_NAME \
  COSMOS_RESOURCE_GROUP; do
  if [[ -z "${!variable_name:-}" ]]; then
    echo "$variable_name is required for the Cosmos secret check." >&2
    exit 1
  fi
done

if [[ "$DATABRICKS_HOST" != https://* ]]; then
  echo "DATABRICKS_HOST must be an HTTPS Databricks workspace URL." >&2
  exit 1
fi

EXPECTED_HOST_VAR="DATABRICKS_${TARGET^^}_HOST"
EXPECTED_HOST="${!EXPECTED_HOST_VAR:-}"

ACTUAL_HOST="$(
  databricks auth describe \
    --output json |
  jq -r '.details.host // .host'
)"

if [[ -n "$EXPECTED_HOST" && "$ACTUAL_HOST" != "$EXPECTED_HOST" ]]; then
  echo "Databricks authentication points to $ACTUAL_HOST, not expected $EXPECTED_HOST." >&2
  exit 1
fi

echo "Checking Databricks Azure DevOps OIDC authentication..."
databricks current-user me \
  --output json >/dev/null

check_and_create_cosmos_secret() {
  local scope="$1"
  local key="$2"
  local connection_string

  echo "Checking Databricks secret scope: $scope"

  if ! databricks secrets list-scopes --output json |
    jq -e --arg scope "$scope" \
      '.scopes[] | select(.name == $scope)' >/dev/null; then
    echo "Databricks secret scope does not exist. Creating Databricks-backed scope: $scope"
    if ! databricks secrets create-scope "$scope"; then
      echo "Unable to create Databricks secret scope: $scope" >&2
      echo "The deployment identity may lack permission to create secret scopes." >&2
      exit 1
    fi
  fi

  if databricks secrets list-secrets "$scope" --output json |
    jq -e --arg key "$key" \
      '.secrets[] | select(.key == $key)' >/dev/null; then
    echo "Cosmos secret already exists: $scope/$key"
    return 0
  fi

  echo "Cosmos secret is missing. Retrieving a connection string from Cosmos..."
  connection_string="$(
    az cosmosdb keys list \
      --name "$COSMOS_ACCOUNT_NAME" \
      --resource-group "$COSMOS_RESOURCE_GROUP" \
      --type connection-strings \
      --query "connectionStrings[0].connectionString" \
      --output tsv
  )"

  if [[ -z "$connection_string" ]]; then
    echo "Unable to retrieve a Cosmos connection string." >&2
    exit 1
  fi

  echo "Creating the missing Databricks secret: $scope/$key"
  if ! printf '%s' "$connection_string" |
    databricks secrets put-secret "$scope" "$key"; then
    unset connection_string
    echo "Unable to create Databricks secret." >&2
    echo "The scope may be Azure Key Vault-backed or the deployment identity may lack WRITE permission." >&2
    exit 1
  fi

  unset connection_string
  echo "Cosmos secret created successfully."
}

check_and_create_cosmos_secret \
  "$COSMOS_CONNECTION_STRING_SECRET_SCOPE" \
  "$COSMOS_CONNECTION_STRING_SECRET_KEY"

# This script deploys only. Prevent an inherited pipeline variable from
# changing the schedule state during deployment. Schedule activation belongs
# to a separate release process.
unset BUNDLE_VAR_schedule_pause_status

echo "Checking Python dependencies..."
python -m pip check

echo "Running Ruff format check..."
python -m ruff format --check .

echo "Running Ruff lint check..."
python -m ruff check .

echo "Validating bundle..."
databricks bundle validate \
  --target "$TARGET" \
  --strict

echo "Deploying bundle..."
databricks bundle deploy \
  --target "$TARGET"

echo "Deployment completed. The job was not started and the schedule was not activated."
