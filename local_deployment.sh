#!/usr/bin/env bash

set -Eeuo pipefail

TARGET="dev"
PROFILE=""
RUN_JOB="${RUN_JOB:-false}"
JOB_KEY="${JOB_KEY:-serverless_lane1_publish}"
COSMOS_SECRET_SCOPE="${COSMOS_SECRET_SCOPE:-}"
COSMOS_SECRET_KEY="${COSMOS_SECRET_KEY:-}"
COSMOS_ACCOUNT_NAME="${COSMOS_ACCOUNT_NAME:-}"
COSMOS_RESOURCE_GROUP="${COSMOS_RESOURCE_GROUP:-}"

usage() {
  cat >&2 <<EOF
Usage: $0 <dev|nonprod> [databricks-profile]

Examples:
  $0 dev DEFAULT
  $0 nonprod NONPROD
  DATABRICKS_PROFILE_DEV=my-local-dev $0 dev
  DATABRICKS_PROFILE_NONPROD=my-local-nonprod $0 nonprod
EOF
  exit 2
}

require_command() {
  command -v "$1" >/dev/null 2>&1 || {
    echo "Required command not found: $1" >&2
    exit 1
  }
}

if [[ "${1:-}" == "--help" || "${1:-}" == "-h" ]]; then
  usage
fi

if [[ -n "${1:-}" ]]; then
  TARGET="$1"
fi

if [[ -n "${2:-}" ]]; then
  PROFILE="$2"
fi

if [[ -z "$PROFILE" ]]; then
  TARGET_PROFILE_VAR="DATABRICKS_PROFILE_${TARGET^^}"
  PROFILE="${!TARGET_PROFILE_VAR:-${DATABRICKS_PROFILE:-}}"
fi

if [[ -z "$PROFILE" ]]; then
  echo "A local Databricks profile is required." >&2
  echo "Pass it as the second argument or set DATABRICKS_PROFILE." >&2
  usage
fi

case "$TARGET" in
  dev)
    COSMOS_SECRET_SCOPE="${COSMOS_SECRET_SCOPE:-tpi-dev-cosmos}"
    COSMOS_SECRET_KEY="${COSMOS_SECRET_KEY:-tpi-dev-cosdb-key}"
    ;;
  nonprod)
    COSMOS_SECRET_SCOPE="${COSMOS_SECRET_SCOPE:-tpi-nonprod-cosmos}"
    COSMOS_SECRET_KEY="${COSMOS_SECRET_KEY:-tpi-nonprod-cosdb-key}"
    ;;
  *)
    echo "Invalid target: $TARGET. Expected dev or nonprod." >&2
    exit 2
    ;;
esac

require_command az
require_command databricks
require_command python
require_command jq

python -m pip --version >/dev/null 2>&1 || {
  echo "Python pip is required." >&2
  exit 1
}

python -m ruff --version >/dev/null 2>&1 || {
  echo "The Python Ruff package is required." >&2
  exit 1
}

python -m pytest --version >/dev/null 2>&1 || {
  echo "The Python pytest package is required." >&2
  exit 1
}

python -m build --version >/dev/null 2>&1 || {
  echo "The Python build package is required." >&2
  exit 1
}

echo "Checking Databricks authentication using profile: $PROFILE"

databricks auth describe \
  --profile "$PROFILE" \
  --output json >/dev/null

echo "Checking Databricks secret scope: $COSMOS_SECRET_SCOPE"

if ! databricks secrets list-scopes --profile "$PROFILE" --output json |
  jq -e --arg scope "$COSMOS_SECRET_SCOPE" \
    '(.scopes? // .)[] | select(.name == $scope)' >/dev/null; then
  echo "Databricks secret scope does not exist. Creating Databricks-backed scope: $COSMOS_SECRET_SCOPE"
  databricks secrets create-scope "$COSMOS_SECRET_SCOPE" \
    --profile "$PROFILE"
fi

if databricks secrets list-secrets "$COSMOS_SECRET_SCOPE" \
  --profile "$PROFILE" --output json |
  jq -e --arg key "$COSMOS_SECRET_KEY" \
    '(.secrets? // .)[] | select(.key == $key)' >/dev/null; then
  echo "Databricks secret already exists: $COSMOS_SECRET_SCOPE/$COSMOS_SECRET_KEY"
else
  : "${COSMOS_ACCOUNT_NAME:?COSMOS_ACCOUNT_NAME is required when the Cosmos secret is missing}"
  : "${COSMOS_RESOURCE_GROUP:?COSMOS_RESOURCE_GROUP is required when the Cosmos secret is missing}"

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

  echo "Creating the missing Databricks secret: $COSMOS_SECRET_SCOPE/$COSMOS_SECRET_KEY"
  if ! printf '%s' "$connection_string" |
    databricks secrets put-secret "$COSMOS_SECRET_SCOPE" "$COSMOS_SECRET_KEY" \
      --profile "$PROFILE"; then
    unset connection_string
    echo "Unable to create Databricks secret." >&2
    exit 1
  fi

  unset connection_string
  echo "Cosmos secret created successfully."
fi

echo "Databricks secret check completed. Its value was not read or displayed."

echo "Running Python dependency check..."
python -m pip check

# echo "Running Ruff format check..."
# python -m ruff format --check .

# echo "Running Ruff lint check..."
# python -m ruff check .

# echo "Running tests..."
# python -m pytest

# echo "Building wheel..."
# rm -rf dist
# python -m build --wheel --outdir dist

# wheel_count="$(find dist -maxdepth 1 -type f -name '*.whl' | wc -l | tr -d ' ')"

# if [[ "$wheel_count" != "1" ]]; then
#   echo "Expected exactly one wheel in dist/, found $wheel_count." >&2
#   exit 1
# fi

echo "Validating development bundle..."

databricks bundle validate \
  --target "$TARGET" \
  --profile "$PROFILE" \
  --strict

echo "Deploying development bundle..."

databricks bundle deploy \
  --target "$TARGET" \
  --profile "$PROFILE"

echo "Development deployment completed."
echo "The job schedule remains paused."

if [[ "$RUN_JOB" == "true" ]]; then
  if [[ "$JOB_KEY" != "serverless_lane1_publish" ]]; then
    echo "Job is not approved for local execution: $JOB_KEY" >&2
    exit 1
  fi

  echo "Running job: $JOB_KEY..."

  databricks bundle run "$JOB_KEY" \
    --target "$TARGET" \
    --profile "$PROFILE"

  echo "Job completed."
else
  echo "The job was not started."
  echo "To run it explicitly:"
  echo "RUN_JOB=true $0 $PROFILE"
fi
