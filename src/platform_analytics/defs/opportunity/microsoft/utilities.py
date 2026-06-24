"""Helper functions for the microsoft jobs pipeline."""
import re
from datetime import datetime, timezone

def now_utc() -> datetime:
    return datetime.now(timezone.utc)

def clean_html_text(text: str) -> str:
    if not text:
        return ""
    # Strip HTML tags
    text = re.sub(r"<[^>]+>", "", text)
    # Normalize whitespace
    text = re.sub(r"\s+", " ", text)
    return text.strip()

def get_work_mode(text: str) -> str:
    t = str(text).lower()
    if "remote" in t or "work from home" in t or "wfh" in t:
        return "Remote"
    if "hybrid" in t:
        return "Hybrid"
    return "Onsite"

def should_keep(location: str, mode: str, desc: str) -> bool:
    text = f"{location} {mode} {desc}".lower()
    blocked = [
        "us only", "usa only", "canada only", "uk only", "europe only",
        "must reside in the us", "citizens only"
    ]
    for b in blocked:
        if b in text:
            return False
    return True

def parse_microsoft_timestamp(ts_val) -> str:
    if not ts_val:
        return ""
    try:
        ts = int(ts_val)
        dt = datetime.fromtimestamp(ts, tz=timezone.utc)
        return dt.strftime("%Y-%m-%d")
    except Exception:
        return str(ts_val)
