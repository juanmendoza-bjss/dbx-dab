from databricks.connect import DatabricksSession

# Initialize Databricks session for the specified profile in the .env file
def databricks_connect() -> DatabricksSession:
    spark = DatabricksSession.builder.getOrCreate()
    return spark