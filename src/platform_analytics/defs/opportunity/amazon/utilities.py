"""Helper functions for the amazon jobs pipeline."""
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

def parse_amazon_date(date_str: str) -> str:
    if not date_str:
        return ""
    date_str = date_str.strip()
    for fmt in ("%B %d, %Y", "%b %d, %Y"):
        try:
            return datetime.strptime(date_str, fmt).strftime("%Y-%m-%d")
        except Exception:
            continue
    return date_str
