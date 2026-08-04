from dotenv import load_dotenv
from pathlib import Path

from config.databricks_connect import databricks_connect

from cosmos.writer import CosmosWriter
from extraction.incremental_extract_service import IncrementalExtractService
from extraction.extract_query_builder import IncrementalExtractQuery
from watermark.watermark_service import WatermarkService

from mapping import cosmos_document
from config.cosmos_settings import load_cosmos_settings

ROOT_DIR = Path(__file__).resolve().parent.parent
WATERMARK_FILE = ROOT_DIR.joinpath("watermark.json")

load_dotenv()  # Load environment variables from .env file
spark = databricks_connect()

watermark_service = WatermarkService(watermark_file=WATERMARK_FILE)

extract_query_builder = IncrementalExtractQuery(Path("sql/extract.sql"))

incremental_extract_service = IncrementalExtractService(
    spark=spark,
    watermark_service=watermark_service,
    extract_query_builder=extract_query_builder
)

candidate_rows_df = incremental_extract_service.run()

print(candidate_rows_df.show(5))

new_watermark = watermark_service.get_new_watermark_value(candidate_rows_df)
watermark_service.update_watermark(new_watermark)

filtered_candidate_rows_df = candidate_rows_df.limit(10)  # Limit to 10 rows for demonstration purposes

print("Creating Cosmos documents from candidate rows...")
cosmos_df = cosmos_document.build_cosmos_documents(filtered_candidate_rows_df)
print(cosmos_df.show(5))

print("Writing Cosmos documents to Cosmos DB...")
settings = load_cosmos_settings()
writer = CosmosWriter(spark=spark, settings=settings)
writer.write(cosmos_df)

