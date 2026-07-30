from config.databricks_connect import databricks_connect
from dotenv import load_dotenv
from pathlib import Path

from extraction.incremental_extract_service import IncrementalExtractService
from extraction.extract_query_builder import IncrementalExtractQuery

load_dotenv()  # Load environment variables from .env file
spark = databricks_connect()

extract_query_builder = IncrementalExtractQuery(Path("sql/extract.sql"))
incremental_extract_service = IncrementalExtractService(spark=spark, extract_query_builder=extract_query_builder)

df = incremental_extract_service.run()

print(df.show(5))


