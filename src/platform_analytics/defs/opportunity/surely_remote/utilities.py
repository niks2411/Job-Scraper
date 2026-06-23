"""Pure helper functions for the SurelyRemote jobs pipeline.

No Dagster imports.  No HTTP calls.  Only string processing.
"""

import json
import re
from datetime import datetime, timezone


def now_utc() -> datetime:
    """Return the current UTC time."""
    return datetime.now(timezone.utc)


def clean_html_text(text: str) -> str:
    """Strip HTML tags and normalise whitespace."""
    text = re.sub(r"<[^>]+>", "", text)
    text = re.sub(r"\s+", " ", text)
    return text.strip()


def extract_html_from_response(raw_text: str) -> str:
    """Extract the HTML string from the SurelyRemote API JSON response.

    The API returns JSON like ``{"html": "<div>...</div>"}``.
    """
    try:
        data = json.loads(raw_text)
        if isinstance(data, dict):
            return data.get("html", "")
        return ""
    except (json.JSONDecodeError, TypeError):
        return raw_text if isinstance(raw_text, str) else ""


def parse_job_cards(html: str) -> list[dict]:
    """Extract job cards from SurelyRemote HTML using regex.

    Each card yields a dict with keys:
    ``job_hash``, ``company``, ``job_title``.
    """
    pattern = re.compile(
        r'href="/job/view/(SR\d+)"'
        r'.*?<p[^>]*>(.*?)</p>'
        r'.*?<h3[^>]*>(.*?)</h3>',
        re.DOTALL,
    )
    cards: list[dict] = []
    for match in pattern.finditer(html):
        job_hash = match.group(1)
        company = clean_html_text(match.group(2))
        job_title = clean_html_text(match.group(3))
        if job_hash and job_title:
            cards.append(
                {
                    "job_hash": job_hash,
                    "company": company,
                    "job_title": job_title,
                }
            )
    return cards


def extract_description(html: str) -> str:
    """Extract job description from detail page HTML."""
    match = re.search(
        r'<article[^>]*class="[^"]*prose-apple[^"]*"[^>]*>([\s\S]*?)</article>',
        html,
    )
    if match:
        return clean_html_text(match.group(1))
    return ""


def extract_summary_field(html: str, field_name: str) -> str:
    """Extract a summary field value (e.g. Employment, Posted) from detail page HTML."""
    pattern = re.compile(
        r'<span[^>]*>[^<]*' + re.escape(field_name) + r'[^<]*</span>\s*<span[^>]*>([\s\S]*?)</span>',
        re.IGNORECASE,
    )
    match = pattern.search(html)
    if match:
        return clean_html_text(match.group(1))
    return ""


def extract_salary(html: str) -> str:
    """Extract estimated salary from detail page HTML."""
    match = re.search(
        r'Estimated Annual Salary Range</p>\s*<p[^>]*>([\s\S]*?)</p>',
        html,
        re.IGNORECASE,
    )
    if match:
        val = clean_html_text(match.group(1))
        if "not specified" in val.lower():
            return ""
        return val
    return ""


def extract_location(html: str) -> str:
    """Extract company base location from detail page HTML."""
    match = re.search(
        r'Probable Company Base</p>\s*<p[^>]*>([\s\S]*?)</p>',
        html,
        re.IGNORECASE,
    )
    if match:
        return clean_html_text(match.group(1))
    return "Remote"

