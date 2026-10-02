"""Client input filename and CSV validation."""
import csv
import io
from .config import MAX_FILE_SIZE_BYTES

def validate_input_csv(raw: bytes, filename: str) -> None:
    if not filename.lower().endswith(".csv"):
        raise ValueError("Only files with a .csv extension can be processed")
    if len(raw) > MAX_FILE_SIZE_BYTES:
        raise ValueError("File exceeds the 1 MB maximum size")
    if not raw:
        raise ValueError("File is empty")
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise ValueError("File is not valid UTF-8") from exc
    sample_lines = [line for line in text.splitlines() if line.strip() and not line.strip().lower().startswith("count=")]
    try:
        detected = csv.Sniffer().sniff("\n".join(sample_lines), delimiters=",;\t|")
    except csv.Error:
        detected = None
    if detected is not None and detected.delimiter != ",":
        raise ValueError(f"Invalid delimiter {detected.delimiter!r}; files must use comma (,) as the delimiter")
    try:
        rows = list(csv.reader(io.StringIO(text, newline=""), dialect=detected or csv.excel, strict=True))
    except csv.Error as exc:
        raise ValueError(f"Malformed CSV: {exc}") from exc
    if not rows or not any(cell.strip() for cell in rows[0]):
        raise ValueError("File is empty")
    if not rows[0] or rows[0][0].strip().lower() != "vrm":
        raise ValueError("First column in the header row must be named vrm")
    if len(rows) < 3:
        raise ValueError("File must contain a header, at least one record, and a count footer")
    footer = rows[-1]
    if len(footer) != 1 or not footer[0].strip().lower().startswith("count="):
        raise ValueError("Last row must contain a count=N footer")
    try:
        expected_count = int(footer[0].split("=", 1)[1].strip())
    except (IndexError, ValueError) as exc:
        raise ValueError("Count footer must be in the form count=N") from exc
    data_rows = rows[1:-1]
    if any(not row for row in data_rows):
        raise ValueError("Each record must contain a VRM in the first column")
    vrms = [row[0].strip() for row in data_rows]
    if any(not vrm for vrm in vrms):
        raise ValueError("VRM values must not be empty")
    if expected_count != len(vrms):
        raise ValueError(f"Footer count mismatch: expected {expected_count}, found {len(vrms)}")

def extract_validated_vrms(raw: bytes) -> list[str]:
    rows = list(csv.reader(io.StringIO(raw.decode("utf-8"), newline="")))
    return [row[0].strip() for row in rows[1:-1]]
