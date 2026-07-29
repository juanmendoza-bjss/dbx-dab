from databricks.connect import DatabricksSession

# Initialize Databricks session for the specified profile in the .env file
def databricks_connect():
    spark = DatabricksSession.builder.getOrCreate()
    return spark