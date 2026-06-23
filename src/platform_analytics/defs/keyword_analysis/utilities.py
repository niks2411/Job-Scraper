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


def previous_full_week_iso():
    today = date.today()
    this_monday = today - timedelta(days=today.weekday())
    last_monday = this_monday - timedelta(days=7)
    last_sunday = this_monday - timedelta(days=1)

    return (
        last_monday.strftime("%Y-%m-%d"),
        last_sunday.strftime("%Y-%m-%d"),
    )
