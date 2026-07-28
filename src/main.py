from config.databricks_connect import databricks_connect

spark = databricks_connect()

sql_file_path = "sql/extract.sql"
with open(sql_file_path, "r", encoding="utf-8") as file:
    sql_query = file.read()

df = spark.sql(sql_query)
df.show(5)

