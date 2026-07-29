from config.databricks_connect import databricks_connect
from dotenv import load_dotenv

import os


load_dotenv()  # Load environment variables from .env file
print(repr(os.getenv("DATABRICKS_CONFIG_PROFILE")))
spark = databricks_connect()

sql_file_path = "sql/extract.sql"
with open(sql_file_path, "r", encoding="utf-8") as file:
    sql_query = file.read()

df = spark.sql(sql_query)
df.show(5)

