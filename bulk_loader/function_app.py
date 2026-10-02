"""Main Azure Functions entry point."""

import azure.functions as func

from blueprints.file_processing import bp as file_processing_bp
from blueprints.malware_scan import bp as malware_scan_bp

app = func.FunctionApp()
app.register_functions(file_processing_bp)
app.register_functions(malware_scan_bp)
