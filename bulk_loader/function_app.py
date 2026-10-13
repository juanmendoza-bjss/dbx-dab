"""Main Azure Functions entry point."""

import azure.functions as func

from blueprints.file_processing import bp as file_processing_bp
from blueprints.malware_results import bp as malware_resuts_bp

app = func.FunctionApp()
app.register_functions(malware_resuts_bp)
app.register_functions(file_processing_bp)
