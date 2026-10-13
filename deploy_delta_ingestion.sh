#!/usr/bin/env bash

set -euo pipefail

TARGET="${1:-}"
PROFILE="${2:-}"

if [[ -z "$TARGET" || -z "$PROFILE" ]]; then
  echo "Usage: $0 <dev|nonprod|prod> <databricks-profile>" >&2
  exit 2
fi

case "$TARGET" in
  dev|nonprod|prod)
    ;;
  *)
    echo "Invalid target: $TARGET" >&2
    exit 2
    ;;
esac

PROFILE_HOST_VAR="DATABRICKS_${TARGET^^}_HOST"
EXPECTED_HOST="${!PROFILE_HOST_VAR:-}"

ACTUAL_HOST="$(
  databricks auth describe \
    --profile "$PROFILE" \
    --output json |
    jq -r '.details.host // .host'
)"

if [[ -n "$EXPECTED_HOST" && "$ACTUAL_HOST" != "$EXPECTED_HOST" ]]; then
  echo "Profile $PROFILE points to $ACTUAL_HOST, not expected $EXPECTED_HOST." >&2
  exit 1
fi

if [[ "$TARGET" == "prod" && "${CONFIRM_PROD:-}" != "yes" ]]; then
  echo "Production deployment requires CONFIRM_PROD=yes." >&2
  exit 1
fi

if [[ -z "$PROFILE" ]]; then
  echo "No Databricks profile configured for target: $TARGET" >&2
  exit 1
fi

command -v python >/dev/null 2>&1 || {
  echo "python is required." >&2
  exit 1
}

command -v ruff >/dev/null 2>&1 || {
  echo "ruff is required." >&2
  exit 1
}

command -v databricks >/dev/null 2>&1 || {
  echo "Databricks CLI is required." >&2
  exit 1
}

echo "Authenticating to Databricks..."
databricks auth login \
  --profile "$PROFILE" \
  --output json >/dev/null

echo "Running Ruff format check..."
ruff format --check .

echo "Running Ruff lint check..."
ruff check .

echo "Building wheel..."
python -m build --wheel

echo "Validating bundle..."
databricks bundle validate \
  --target "$TARGET" \
  --profile "$PROFILE" \
  --strict

echo "Deploying bundle..."
databricks bundle deploy \
  --target "$TARGET" \
  --profile "$PROFILE"

if [[ "$RUN_JOB" == "true" ]]; then
  echo "Running Job: $JOB_KEY"
  databricks bundle run "$JOB_KEY" \
    --target "$TARGET" \
    --profile "$PROFILE"
else
  echo "Deployment completed. Job was not started."
  echo "To run it explicitly:"
  echo "RUN_JOB=true $0 $TARGET"
fi