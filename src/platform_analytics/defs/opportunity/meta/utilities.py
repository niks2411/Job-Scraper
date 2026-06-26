"""Helper functions for the Meta jobs scraping pipeline."""
import re
from datetime import datetime, timezone
import html

def now_utc() -> datetime:
    return datetime.now(timezone.utc)

def clean_html_text(text: str) -> str:
    if not text:
        return ""
    # Decode HTML entities
    text = html.unescape(text)
    # Replace non-breaking spaces with standard spaces
    text = text.replace("\xa0", " ")
    # Strip HTML tags
    text = re.sub(r"<[^>]+>", "", text)
    # Normalize line breaks (maximum of two consecutive newlines)
    text = re.sub(r"\r\n|\r|\n", "\n", text)
    text = re.sub(r"\n\s*\n+", "\n\n", text)
    # Strip whitespace on individual lines
    lines = [line.strip() for line in text.split("\n")]
    text = "\n".join(lines)
    # Normalize consecutive horizontal spaces (including non-breaking spaces)
    text = re.sub(r"[ \t]+", " ", text)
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

def parse_iso_date(date_str: str) -> str:
    """Parse ISO date strings into YYYY-MM-DD format."""
    if not date_str:
        return ""
    try:
        # Date string could be like "2026-06-22T09:11:00-07:00" or "2026-06-22"
        # Extract YYYY-MM-DD prefix
        match = re.match(r"^(\d{4}-\d{2}-\d{2})", str(date_str).strip())
        if match:
            return match.group(1)
        return str(date_str)
    except Exception:
        return str(date_str)
