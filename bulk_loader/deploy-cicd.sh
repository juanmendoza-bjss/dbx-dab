#!/usr/bin/env bash

# Non-interactive CI/CD deployment for the bulk-loader Function App.
#
# Azure authentication must be established by the pipeline before this script
# runs, for example through an Azure service connection, workload identity, or
# service principal. This script deliberately does not run `az login`.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

APP_NAME="${APP_NAME:?APP_NAME must be supplied by the pipeline}"
RESOURCE_GROUP="${RESOURCE_GROUP:?RESOURCE_GROUP must be supplied by the pipeline}"

: "${BULK_STORAGE_CONTAINER:?BULK_STORAGE_CONTAINER must be supplied}"
: "${BULK_LANDING_DIRECTORY:?BULK_LANDING_DIRECTORY must be supplied}"
: "${BULK_READ_DIRECTORY:?BULK_READ_DIRECTORY must be supplied}"
: "${BULK_QUEUE_NAME:?BULK_QUEUE_NAME must be supplied}"
: "${BULK_QUEUE_STORAGE_CONNECTION_SETTING:?BULK_QUEUE_STORAGE_CONNECTION_SETTING must be supplied}"
: "${BULK_STORAGE_ACCOUNT_URL:?BULK_STORAGE_ACCOUNT_URL must be supplied}"
: "${BULK_QUEUE_ACCOUNT_URL:?BULK_QUEUE_ACCOUNT_URL must be supplied}"
: "${INSURANCE_API_URL:?INSURANCE_API_URL must be supplied}"
: "${INSURANCE_API_TIMEOUT_SECONDS:?INSURANCE_API_TIMEOUT_SECONDS must be supplied}"

command -v az >/dev/null 2>&1 || {
  echo "Azure CLI (az) is required." >&2
  exit 1
}

command -v func >/dev/null 2>&1 || {
  echo "Azure Functions Core Tools (func) is required." >&2
  exit 1
}

if ! az account show >/dev/null 2>&1; then
  echo "No Azure CLI authentication was found. Configure the pipeline's Azure service connection first." >&2
  exit 1
fi

if ! [[ "$INSURANCE_API_TIMEOUT_SECONDS" =~ ^[0-9]+([.][0-9]+)?$ ]] ||
   [[ "$INSURANCE_API_TIMEOUT_SECONDS" == "0" ]]; then
  echo "INSURANCE_API_TIMEOUT_SECONDS must be a positive number." >&2
  exit 1
fi

if [[ "$BULK_STORAGE_ACCOUNT_URL" == *"<"* || "$BULK_QUEUE_ACCOUNT_URL" == *"<"* ||
      "$INSURANCE_API_URL" == *"<"* ]]; then
  echo "Deployment settings still contain placeholder values." >&2
  exit 1
fi

echo "Validating target Function App..."
az functionapp show \
  --name "$APP_NAME" \
  --resource-group "$RESOURCE_GROUP" \
  --query "{name:name,state:state,resourceGroup:resourceGroup}" \
  --output table

echo "Running unit tests..."
if [[ -x "$SCRIPT_DIR/.venv/bin/python" ]]; then
  "$SCRIPT_DIR/.venv/bin/python" -m pytest "$SCRIPT_DIR/tests" -q
else
  python3 -m pytest "$SCRIPT_DIR/tests" -q
fi

echo "Checking Python source syntax..."
python3 -m py_compile \
  "$SCRIPT_DIR/function_app.py" \
  "$SCRIPT_DIR"/blueprints/*.py \
  "$SCRIPT_DIR"/shared/*.py

# AzureWebJobsStorage is intentionally not required here. The queue trigger
# still uses the connection-setting name supplied above, and the setting may
# already be managed securely by the Function App or deployment platform.
APP_SETTINGS=(
  "BULK_STORAGE_CONTAINER=$BULK_STORAGE_CONTAINER"
  "BULK_LANDING_DIRECTORY=$BULK_LANDING_DIRECTORY"
  "BULK_READ_DIRECTORY=$BULK_READ_DIRECTORY"
  "BULK_QUEUE_NAME=$BULK_QUEUE_NAME"
  "BULK_QUEUE_STORAGE_CONNECTION_SETTING=$BULK_QUEUE_STORAGE_CONNECTION_SETTING"
  "BULK_STORAGE_ACCOUNT_URL=$BULK_STORAGE_ACCOUNT_URL"
  "BULK_QUEUE_ACCOUNT_URL=$BULK_QUEUE_ACCOUNT_URL"
  "INSURANCE_API_URL=$INSURANCE_API_URL"
  "INSURANCE_API_TIMEOUT_SECONDS=$INSURANCE_API_TIMEOUT_SECONDS"
  "BULK_USE_AZURE_CLI_CREDENTIAL=false"
  "AzureWebJobs.ClientCsvBulkProcessing.Disabled=false"
)

# Supplying this value is optional, but allows a pipeline to update it from a
# secret variable when the Function App is not already configured.
if [[ -n "${AZURE_WEBJOBS_STORAGE:-}" ]]; then
  APP_SETTINGS+=("AzureWebJobsStorage=$AZURE_WEBJOBS_STORAGE")
fi

echo "Updating Function App settings..."
az functionapp config appsettings set \
  --name "$APP_NAME" \
  --resource-group "$RESOURCE_GROUP" \
  --settings "${APP_SETTINGS[@]}" \
  --output none

echo "Publishing Function App..."
cd "$SCRIPT_DIR"
func azure functionapp publish "$APP_NAME" --build remote

echo "Verifying deployed functions..."
FUNCTIONS="$(func azure functionapp list-functions "$APP_NAME")"
printf '%s\n' "$FUNCTIONS"

grep -q "ProcessMalwareScanResult" <<<"$FUNCTIONS" || {
  echo "ProcessMalwareScanResult was not found after deployment." >&2
  exit 1
}

grep -q "ClientCsvBulkProcessing" <<<"$FUNCTIONS" || {
  echo "ClientCsvBulkProcessing was not found after deployment." >&2
  exit 1
}

echo "CI/CD deployment completed successfully."
