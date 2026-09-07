from azure.identity import DefaultAzureCredential
from azure.cosmos import CosmosClient


credential = DefaultAzureCredential()

client = CosmosClient("https://tpi-dev-cosdb.documents.azure.com:443/", credential=credential)

db = client.get_database_client("tpi-service-db")
container = db.get_container_client("tpi-latest-vehicle-policies")

query = "SELECT VALUE COUNT(1) FROM c"

count = list(container.query_items(query=query, enable_cross_partition_query=True))[0]

print(count)
