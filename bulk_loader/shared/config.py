import os

STORAGE_CONNECTION_SETTING = os.getenv(
    "STORAGE_CONNECTION_SETTING", "AzureWebJobsStorage"
)
STORAGE_ACCOUNT_URL = os.getenv("BULK_STORAGE_ACCOUNT_URL", "")
QUEUE_ACCOUNT_URL = os.getenv("BULK_QUEUE_ACCOUNT_URL", "")
LANDING_DIRECTORY = os.getenv("BULK_LANDING_DIRECTORY", "")
READ_DIRECTORY = os.getenv("BULK_READ_DIRECTORY", "")
READY_TO_PROCESS_CONTAINER = os.getenv(
    "BULK_READY_TO_PROCESS_CONTAINER",
    "readytoprocess",
)
INSURANCE_API_URL = os.getenv("INSURANCE_API_URL", "")
INSURANCE_API_TIMEOUT_SECONDS = float(os.getenv("INSURANCE_API_TIMEOUT_SECONDS", "30"))
BASE_OUTPUT_FIELDS = ["vrm", "api_status_code", "api_status_message"]
PAYLOAD_OUTPUT_FIELDS = [
    "policy_nbr", "ppcc", "cou_code", "cou_description", "eff_date", "exp_date",
    "type", "insurer", "usage_taxi_phv", "usage_goods", "usage_commercial",
    "policyholder_name", "policyholder_age", "policyholder_postcode",
]
for driver_number in range(1, 7):
    PAYLOAD_OUTPUT_FIELDS.extend([
        f"named_driver_{driver_number}_name",
        f"named_driver_{driver_number}_age",
        f"named_driver_{driver_number}_excluded",
    ])
PAYLOAD_OUTPUT_FIELDS.extend(["create_date", "update_date", "upload_date"])
QUEUE_NAME = os.getenv("BULK_QUEUE_NAME", "")
OUTBOUND_BLOB_TAGS = {
    "Retention": "5Days",
    "FileType": "Outbound",
}
