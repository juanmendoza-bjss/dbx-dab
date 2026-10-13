import csv
import io
from datetime import datetime
from pathlib import PurePosixPath

from .timestamps import utc_timestamp
from .config import BASE_OUTPUT_FIELDS, PAYLOAD_OUTPUT_FIELDS, READ_DIRECTORY


def output_name(client: str, filename: str, completed_at: datetime) -> str:
    source = PurePosixPath(filename)
    stem = source.stem
    stamp = utc_timestamp(completed_at)
    output = f"{READ_DIRECTORY}/{client}/{stem}_{stamp}.csv"
    return output


def build_output_csv(rows: list[dict[str, str]]) -> bytes:
    output = io.StringIO(newline="")
    output_fields = list(BASE_OUTPUT_FIELDS) + list(PAYLOAD_OUTPUT_FIELDS)
    for row in rows:
        for field in row:
            if field not in output_fields:
                output_fields.append(field)

    writer = csv.DictWriter(output, fieldnames=output_fields, lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    return output.getvalue().encode("utf-8")