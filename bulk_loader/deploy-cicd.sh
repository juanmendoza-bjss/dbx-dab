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
AZURE_SUBSCRIPTION_ID="${AZURE_SUBSCRIPTION_ID:?AZURE_SUBSCRIPTION_ID must be supplied by the pipeline}"
EVENT_GRID_TOPIC_NAME="${EVENT_GRID_TOPIC_NAME:?EVENT_GRID_TOPIC_NAME must be supplied by the pipeline}"
EVENT_GRID_SUBSCRIPTION_NAME="${EVENT_GRID_SUBSCRIPTION_NAME:?EVENT_GRID_SUBSCRIPTION_NAME must be supplied by the pipeline}"

: "${BULK_LANDING_DIRECTORY:?BULK_LANDING_DIRECTORY must be supplied}"
: "${BULK_READ_DIRECTORY:?BULK_READ_DIRECTORY must be supplied}"
: "${BULK_QUEUE_NAME:?BULK_QUEUE_NAME must be supplied}"
: "${STORAGE_CONNECTION_SETTING:?STORAGE_CONNECTION_SETTING must be supplied}"
: "${BULK_STORAGE_ACCOUNT_URL:?BULK_STORAGE_ACCOUNT_URL must be supplied}"
: "${BULK_QUEUE_ACCOUNT_URL:?BULK_QUEUE_ACCOUNT_URL must be supplied}"
: "${BULK_READY_TO_PROCESS_CONTAINER:?BULK_READY_TO_PROCESS_CONTAINER must be supplied}"
: "${INSURANCE_API_URL:?INSURANCE_API_URL must be supplied}"
: "${INSURANCE_API_TIMEOUT_SECONDS:?INSURANCE_API_TIMEOUT_SECONDS must be supplied}"
: "${AZURE_WEBJOBS_STORAGE:?AZURE_WEBJOBS_STORAGE must be supplied as a pipeline secret}"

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

az account set --subscription "$AZURE_SUBSCRIPTION_ID"

ACTIVE_SUBSCRIPTION_ID="$(az account show --query id --output tsv)"
if [[ "$ACTIVE_SUBSCRIPTION_ID" != "$AZURE_SUBSCRIPTION_ID" ]]; then
  echo "Azure subscription selection failed." >&2
  echo "Expected: $AZURE_SUBSCRIPTION_ID" >&2
  echo "Actual:   $ACTIVE_SUBSCRIPTION_ID" >&2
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
  "BULK_LANDING_DIRECTORY=$BULK_LANDING_DIRECTORY"
  "BULK_READ_DIRECTORY=$BULK_READ_DIRECTORY"
  "BULK_QUEUE_NAME=$BULK_QUEUE_NAME"
  "STORAGE_CONNECTION_SETTING=$STORAGE_CONNECTION_SETTING"
  "BULK_STORAGE_ACCOUNT_URL=$BULK_STORAGE_ACCOUNT_URL"
  "BULK_QUEUE_ACCOUNT_URL=$BULK_QUEUE_ACCOUNT_URL"
  "BULK_READY_TO_PROCESS_CONTAINER=$BULK_READY_TO_PROCESS_CONTAINER"
  "INSURANCE_API_URL=$INSURANCE_API_URL"
  "INSURANCE_API_TIMEOUT_SECONDS=$INSURANCE_API_TIMEOUT_SECONDS"
  "BULK_USE_AZURE_CLI_CREDENTIAL=false"
  "AzureWebJobsStorage=$AZURE_WEBJOBS_STORAGE"
  "AzureWebJobs.ClientCsvBulkProcessing.Disabled=false"
)

echo "Updating Function App settings..."
az functionapp config appsettings set \
  --name "$APP_NAME" \
  --resource-group "$RESOURCE_GROUP" \
  --settings "${APP_SETTINGS[@]}" \
  --output none

echo "Validating queue connection setting..."
QUEUE_CONNECTION_SETTING_EXISTS="$({
  az functionapp config appsettings list \
    --name "$APP_NAME" \
    --resource-group "$RESOURCE_GROUP" \
    --query "[?name=='$STORAGE_CONNECTION_SETTING'] | length(@)" \
    --output tsv
})"

if [[ "$QUEUE_CONNECTION_SETTING_EXISTS" != "1" ]]; then
  echo "Queue connection setting '$STORAGE_CONNECTION_SETTING' is not configured." >&2
  exit 1
fi

TOPIC_RESOURCE_ID="/subscriptions/$AZURE_SUBSCRIPTION_ID/resourceGroups/$RESOURCE_GROUP/providers/Microsoft.EventGrid/topics/$EVENT_GRID_TOPIC_NAME"

echo "Validating Event Grid subscription..."
EVENT_SUBSCRIPTION_STATE="$(az eventgrid event-subscription show \
  --name "$EVENT_GRID_SUBSCRIPTION_NAME" \
  --source-resource-id "$TOPIC_RESOURCE_ID" \
  --query "properties.provisioningState" \
  --output tsv)"

if [[ "$EVENT_SUBSCRIPTION_STATE" != "Succeeded" ]]; then
  echo "Event Grid subscription is not ready: $EVENT_SUBSCRIPTION_STATE" >&2
  exit 1
fi

EVENT_ENDPOINT_TYPE="$(az eventgrid event-subscription show \
  --name "$EVENT_GRID_SUBSCRIPTION_NAME" \
  --source-resource-id "$TOPIC_RESOURCE_ID" \
  --query "properties.destination.endpointType" \
  --output tsv)"

if [[ "$EVENT_ENDPOINT_TYPE" != "AzureFunction" ]]; then
  echo "Event Grid endpoint type is '$EVENT_ENDPOINT_TYPE', expected 'AzureFunction'." >&2
  exit 1
fi

EXPECTED_FUNCTION_RESOURCE_ID="/subscriptions/$AZURE_SUBSCRIPTION_ID/resourceGroups/$RESOURCE_GROUP/providers/Microsoft.Web/sites/$APP_NAME/functions/ProcessMalwareScanResult"
EVENT_FUNCTION_RESOURCE_ID="$(az eventgrid event-subscription show \
  --name "$EVENT_GRID_SUBSCRIPTION_NAME" \
  --source-resource-id "$TOPIC_RESOURCE_ID" \
  --query "properties.destination.properties.resourceId" \
  --output tsv)"

if [[ "$EVENT_FUNCTION_RESOURCE_ID" != "$EXPECTED_FUNCTION_RESOURCE_ID" ]]; then
  echo "Event Grid subscription targets the wrong function." >&2
  echo "Expected: $EXPECTED_FUNCTION_RESOURCE_ID" >&2
  echo "Actual:   $EVENT_FUNCTION_RESOURCE_ID" >&2
  exit 1
fi

INBOUND_FILTER_VALUES="$(az eventgrid event-subscription show \
  --name "$EVENT_GRID_SUBSCRIPTION_NAME" \
  --source-resource-id "$TOPIC_RESOURCE_ID" \
  --query "properties.filter.advancedFilters[?key=='data.blobUri' && operatorType=='StringContains'].values[]" \
  --output tsv)"

if ! grep -Fxq "/inbound/" <<<"$INBOUND_FILTER_VALUES"; then
  echo "Event Grid filter data.blobUri StringContains /inbound/ was not found." >&2
  exit 1
fi

if grep -Fxq "/landing/" <<<"$INBOUND_FILTER_VALUES"; then
  echo "Event Grid filter still contains the obsolete /landing/ path." >&2
  exit 1
fi

API_EVENTS_FILTER_VALUES="$(az eventgrid event-subscription show \
  --name "$EVENT_GRID_SUBSCRIPTION_NAME" \
  --source-resource-id "$TOPIC_RESOURCE_ID" \
  --query "properties.filter.advancedFilters[?key=='data.blobUri' && operatorType=='StringNotContains'].values[]" \
  --output tsv)"

if ! grep -Fxq "/api-events/" <<<"$API_EVENTS_FILTER_VALUES"; then
  echo "Event Grid filter data.blobUri StringNotContains /api-events/ was not found." >&2
  exit 1
fi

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
