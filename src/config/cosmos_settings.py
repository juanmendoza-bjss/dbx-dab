import os


class CosmosSettings:
    """
    Cosmos settings class to hold configuration values for the application.
    """

    def __init__(
        self,
        cosmos_endpoint: str,
        cosmos_key: str,
        cosmos_database: str,
        cosmos_container: str,
    ) -> None:
        self.cosmos_endpoint = cosmos_endpoint
        self.cosmos_key = cosmos_key
        self.cosmos_database = cosmos_database
        self.cosmos_container = cosmos_container

    def connector_options(self) -> dict[str, str]:
        return {
            "spark.cosmos.accountEndpoint": self.cosmos_endpoint,
            "spark.cosmos.accountKey": self.cosmos_key,
            "spark.cosmos.database": self.cosmos_database,
            "spark.cosmos.container": self.cosmos_container,
        }


def load_cosmos_settings() -> CosmosSettings:
    """
    Load the Cosmos settings from environment variables.
    """
    return CosmosSettings(
        cosmos_endpoint=os.getenv("COSMOS_ENDPOINT"),
        cosmos_key=os.getenv("COSMOS_KEY"),
        cosmos_database=os.getenv("COSMOS_DATABASE"),
        cosmos_container=os.getenv("COSMOS_CONTAINER_NAME"),
    )
