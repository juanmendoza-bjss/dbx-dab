import csv
import io
from datetime import datetime
from pathlib import PurePosixPath

from .config import BASE_OUTPUT_FIELDS, PAYLOAD_OUTPUT_FIELDS, READ_DIRECTORY


def build_output_name(client: str, filename: str, completed_at: datetime) -> str:
    source = PurePosixPath(filename)
    stamp = completed_at.strftime("%Y%m%d%H%M%S")
    return f"{READ_DIRECTORY}/{client}/{source.stem}_{stamp}.csv"


def build_output_csv(rows: list[dict[str, str]]) -> bytes:
    output = io.StringIO(newline="")
    fields = list(BASE_OUTPUT_FIELDS) + list(PAYLOAD_OUTPUT_FIELDS)
    for row in rows:
        for field in row:
            if field not in fields:
                fields.append(field)
    writer = csv.DictWriter(output, fieldnames=fields, lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    return output.getvalue().encode("utf-8")
