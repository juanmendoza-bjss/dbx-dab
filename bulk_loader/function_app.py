"""Main Azure Functions application entry point."""

import azure.functions as func

from blueprints.file_processing import bp as file_processing_bp

app = func.FunctionApp()
app.register_functions(file_processing_bp)
