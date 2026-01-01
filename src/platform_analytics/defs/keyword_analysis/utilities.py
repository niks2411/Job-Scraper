from datetime import date, datetime, timezone, timedelta
import uuid


def now_utc():
    return datetime.now(timezone.utc)


def canonicalize(q: str) -> str:
    return " ".join(q.lower().strip().split()) if q else ""


def make_uuid_from_str(s: str):
    return str(uuid.uuid5(uuid.NAMESPACE_URL, s))


def get_week_start() -> date:
    today = date.today()
    return today - timedelta(days=today.weekday())
