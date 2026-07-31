from dotenv import load_dotenv
from pathlib import Path

from config.databricks_connect import databricks_connect

from extraction.incremental_extract_service import IncrementalExtractService
from extraction.extract_query_builder import IncrementalExtractQuery
from watermark.watermark_service import WatermarkService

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

df = incremental_extract_service.run()

print(df.show(5))

new_watermark = watermark_service.get_new_watermark_value(df)
watermark_service.update_watermark(new_watermark)


