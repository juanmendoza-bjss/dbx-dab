#!/usr/bin/env bash

set -euo pipefail

# Deploy the current Function App to Azure.
#
# Temporary integration test: ProcessMalwareScanResult writes a clean-file
# message to the queue. ClientCsvBulkProcessing is kept disabled so the
# message remains visible in Storage Queue for inspection.

APP_NAME="${APP_NAME:-tpi-dev-fun-insurancecheck-bulk}"
RESOURCE_GROUP="${RESOURCE_GROUP:-mib-dev-uks-tpis-rg}"
PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

ENV_FILE="${ENV_FILE:-$PROJECT_DIR/.env}"
if [[ ! -f "$ENV_FILE" ]]; then
  echo "Environment file not found: $ENV_FILE" >&2
  exit 1
fi

# Load deployment values from .env without echoing them. The existing file
# uses the older variable names, so map those names to the names consumed by
# function_app.py when the newer names are not already present.
set -a
# shellcheck disable=SC1090
source "$ENV_FILE"
set +a

BULK_STORAGE_CONTAINER="${BULK_STORAGE_CONTAINER:-${CONTAINER_NAME:-}}"
BULK_LANDING_DIRECTORY="${BULK_LANDING_DIRECTORY:-${LANDING_DIRECTORY:-}}"
BULK_READ_DIRECTORY="${BULK_READ_DIRECTORY:-${READ_DIRECTORY:-}}"

# Environment-specific application settings must be supplied by the caller.
# Example:
#   BULK_STORAGE_CONTAINER=testing \
#   BULK_LANDING_DIRECTORY=landing \
#   BULK_READ_DIRECTORY=read \
#   BULK_QUEUE_NAME=tpi-dev-bulk-loader-que \
#   BULK_QUEUE_STORAGE_CONNECTION_SETTING=AzureWebJobsStorage \
#   BULK_STORAGE_ACCOUNT_URL=https://<storage-account>.blob.core.windows.net \
#   BULK_QUEUE_ACCOUNT_URL=https://<storage-account>.queue.core.windows.net \
#   INSURANCE_API_URL=https://... \
#   INSURANCE_API_TIMEOUT_SECONDS=30 \
#   ./deploy.sh
# These values can instead be placed in .env. The existing legacy names
# CONTAINER_NAME, LANDING_DIRECTORY, and READ_DIRECTORY are also supported.
#
# AZURE_WEBJOBS_STORAGE is optional here because the existing Azure setting
# can be retained without exposing its secret in the shell. If supplied, it
# replaces the Function App's AzureWebJobsStorage setting.
REQUIRED_SETTINGS=(
  BULK_STORAGE_CONTAINER
  BULK_LANDING_DIRECTORY
  BULK_READ_DIRECTORY
  BULK_QUEUE_NAME
  BULK_QUEUE_STORAGE_CONNECTION_SETTING
  BULK_STORAGE_ACCOUNT_URL
  BULK_QUEUE_ACCOUNT_URL
  INSURANCE_API_URL
  INSURANCE_API_TIMEOUT_SECONDS
)

for setting_name in "${REQUIRED_SETTINGS[@]}"; do
  if [[ -z "${!setting_name:-}" ]]; then
    echo "Missing required deployment variable: $setting_name" >&2
    exit 1
  fi
done

if ! [[ "$INSURANCE_API_TIMEOUT_SECONDS" =~ ^[0-9]+([.][0-9]+)?$ ]] || \
   [[ "$INSURANCE_API_TIMEOUT_SECONDS" == "0" ]]; then
  echo "INSURANCE_API_TIMEOUT_SECONDS must be a positive number." >&2
  exit 1
fi

command -v az >/dev/null 2>&1 || {
  echo "Azure CLI (az) is required but was not found in PATH." >&2
  exit 1
}

command -v func >/dev/null 2>&1 || {
  echo "Azure Functions Core Tools (func) is required but was not found in PATH." >&2
  exit 1
}

if ! az account show >/dev/null 2>&1; then
  echo "No Azure CLI session is active. Run: az login" >&2
  exit 1
fi

echo "Checking target Function App..."
az functionapp show \
  --name "$APP_NAME" \
  --resource-group "$RESOURCE_GROUP" \
  --query "{name:name,state:state,resourceGroup:resourceGroup}" \
  --output table

echo "Checking Python source syntax..."
python3 -m py_compile "$PROJECT_DIR/function_app.py"

echo "Configuring Function App settings..."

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
  "AzureWebJobs.ClientCsvBulkProcessing.Disabled=true"
)

if [[ -n "${AZURE_WEBJOBS_STORAGE:-}" ]]; then
  APP_SETTINGS+=("AzureWebJobsStorage=$AZURE_WEBJOBS_STORAGE")
else
  storage_setting_exists="$({
    az functionapp config appsettings list \
      --name "$APP_NAME" \
      --resource-group "$RESOURCE_GROUP" \
      --query "[?name=='AzureWebJobsStorage'] | length(@)" \
      --output tsv
  })"
  if [[ "$storage_setting_exists" != "1" ]]; then
    echo "AzureWebJobsStorage is not configured on the Function App." >&2
    echo "Set AZURE_WEBJOBS_STORAGE before deployment or configure it in Azure." >&2
    exit 1
  fi
fi

az functionapp config appsettings set \
  --name "$APP_NAME" \
  --resource-group "$RESOURCE_GROUP" \
  --settings "${APP_SETTINGS[@]}" \
  --output none

echo "Publishing Function App from $PROJECT_DIR..."
cd "$PROJECT_DIR"
func azure functionapp publish "$APP_NAME" --build remote

echo "Deployed functions:"
FUNCTIONS="$(func azure functionapp list-functions "$APP_NAME")"
printf '%s\n' "$FUNCTIONS"

if ! grep -q "ProcessMalwareScanResult" <<<"$FUNCTIONS"; then
  echo "ProcessMalwareScanResult was not found after deployment." >&2
  exit 1
fi

if ! grep -q "ClientCsvBulkProcessing" <<<"$FUNCTIONS"; then
  echo "ClientCsvBulkProcessing was not found after deployment." >&2
  exit 1
fi

echo
echo "Deployment completed."
echo "ProcessMalwareScanResult is available for Event Grid events."
echo "ClientCsvBulkProcessing is temporarily disabled for queue inspection."
echo "Configure the Event Grid subscription endpoint to reach ProcessMalwareScanResult."
