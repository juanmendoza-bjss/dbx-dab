from databricks.connect import DatabricksSession

# Initialize Databricks session for the specified profile in the .databrickscfg file
def databricks_connect():
    spark = DatabricksSession.builder.serverless().profile("mib-silver-sbx-sp").getOrCreate()
    return spark