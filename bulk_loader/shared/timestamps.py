from datetime import datetime, timezone

def utc_timestamp(value: datetime) -> str:
    return value.strftime("%Y%m%d%H%M%S")

def utc_now() -> datetime:
    return datetime.now(timezone.utc)