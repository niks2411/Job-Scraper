"""Pure helper functions for the LinkedIn jobs pipeline.

No Dagster imports.  No scraping logic.  No state.
Every function is independently testable.
"""

import html as html_module
import re
import uuid
from datetime import datetime, timezone


# ---------------------------------------------------------------------------
# General helpers
# ---------------------------------------------------------------------------

def now_utc() -> datetime:
    """Return the current UTC datetime."""
    return datetime.now(timezone.utc)


def clean_html(text: str) -> str:
    """Strip HTML tags, decode entities, and normalise whitespace."""
    if not text:
        return ""
    text = html_module.unescape(text)
    text = re.sub(r"<[^>]+>", " ", text)
    text = re.sub(r"\s+", " ", text)
    return text.strip()


def make_job_id(url: str) -> str:
    """Extract the numeric LinkedIn job ID from a URL.

    Falls back to a deterministic UUID-5 when no numeric ID is found.
    """
    match = re.search(r"-(\d+)(?:\?|$|/)", url)
    if match:
        return match.group(1)
    match = re.search(r"/view/[^/]*?(\d{5,})", url)
    if match:
        return match.group(1)
    return str(uuid.uuid5(uuid.NAMESPACE_URL, url))


# ---------------------------------------------------------------------------
# Search-results card extraction
# ---------------------------------------------------------------------------

def extract_card_title(card_html: str) -> str:
    m = re.search(
        r'<h3[^>]*class="[^"]*base-search-card__title[^"]*"[^>]*>([\s\S]*?)</h3>',
        card_html,
    )
    return clean_html(m.group(1)) if m else ""


def extract_card_company(card_html: str) -> str:
    m = re.search(
        r'<h4[^>]*class="[^"]*base-search-card__subtitle[^"]*"[^>]*>([\s\S]*?)</h4>',
        card_html,
    )
    return clean_html(m.group(1)) if m else ""


def extract_card_location(card_html: str) -> str:
    m = re.search(
        r'<span[^>]*class="[^"]*job-search-card__location[^"]*"[^>]*>([\s\S]*?)</span>',
        card_html,
    )
    return clean_html(m.group(1)) if m else ""


def extract_card_url(card_html: str) -> str:
    m = re.search(
        r'href="(https?://[^"]*linkedin\.com/jobs/view/[^"?]+)',
        card_html,
    )
    return m.group(1) if m else ""


def extract_card_date(card_html: str) -> str:
    m = re.search(r'<time[^>]*>([\s\S]*?)</time>', card_html)
    return clean_html(m.group(1)) if m else ""


# ---------------------------------------------------------------------------
# Job-detail page extraction
# ---------------------------------------------------------------------------

def extract_title(html: str) -> str:
    patterns = [
        r'"title"\s*:\s*"([^"]+)"',
        r"<title[^>]*>([\s\S]*?)(?:\s*[-|]|</title>)",
        r"<h1[^>]*>([\s\S]*?)</h1>",
    ]
    for p in patterns:
        m = re.search(p, html)
        if m:
            result = clean_html(m.group(1))
            if result:
                return result
    return ""


def extract_company(html: str) -> str:
    patterns = [
        r'"companyName"\s*:\s*"([^"]+)"',
        r'"hiringOrganization"\s*:\s*\{[^}]*"name"\s*:\s*"([^"]+)"',
        r'topcard__org-name-link[^>]*>([\s\S]*?)</a>',
        r'sub-nav-cta__optional-url[^>]*>([\s\S]*?)</a>',
    ]
    for p in patterns:
        m = re.search(p, html)
        if m:
            result = clean_html(m.group(1))
            if result:
                return result
    return ""


def extract_location(html: str) -> str:
    patterns = [
        r'"formattedLocation"\s*:\s*"([^"]+)"',
        r'"addressLocality"\s*:\s*"([^"]+)"',
        r'topcard__flavor--bullet[^>]*>([\s\S]*?)</span>',
        r'sub-nav-cta__meta-text[^>]*>([\s\S]*?)</span>',
    ]
    for p in patterns:
        m = re.search(p, html)
        if m:
            result = clean_html(m.group(1))
            if result:
                return result
    return ""


def extract_description(html: str) -> str:
    patterns = [
        r'show-more-less-html__markup[^>]*>([\s\S]*?)</div>',
        r'"description"\s*:\s*"([\s\S]*?)"(?:\s*[,}])',
        r'<meta[^>]*name="description"[^>]*content="([^"]*)"',
    ]
    for p in patterns:
        m = re.search(p, html)
        if m:
            result = clean_html(m.group(1))
            if result:
                return result
    return ""


def extract_description_html(html: str) -> str:
    """Return raw (un-stripped) HTML of the job description section."""
    patterns = [
        r'show-more-less-html__markup[^>]*>([\s\S]*?)</div>',
        r'"description"\s*:\s*"([\s\S]*?)"(?:\s*[,}])',
        r'<meta[^>]*name="description"[^>]*content="([^"]*)"',
    ]
    for p in patterns:
        m = re.search(p, html)
        if m and m.group(1).strip():
            return m.group(1)
    return ""


def extract_employment_type(html: str) -> str:
    m = re.search(r'"employmentType"\s*:\s*"([^"]+)"', html)
    return m.group(1) if m else ""


def extract_posted_date(html: str) -> str:
    m = re.search(r'"datePosted"\s*:\s*"([^"]+)"', html)
    return m.group(1) if m else ""


def extract_applicants(html: str) -> str:
    patterns = [
        r"Over\s*(\d[\d,]*)\s*applicants?",
        r"(\d[\d,]*)\s*applicants?",
    ]
    for p in patterns:
        m = re.search(p, html, re.IGNORECASE)
        if m:
            return clean_html(m.group(0))
    return ""


def extract_salary(html: str) -> str:
    patterns = [
        r"[\$₹€£]\s*[\d,]+(?:\.\d+)?\s*[-–to]+\s*[\$₹€£]?\s*[\d,]+(?:\.\d+)?",
        r'"baseSalary"[^}]*"minValue"\s*:\s*([\d,.]+)[^}]*"maxValue"\s*:\s*([\d,.]+)',
    ]
    for p in patterns:
        m = re.search(p, html, re.IGNORECASE)
        if m:
            return clean_html(m.group(0))
    return ""


def extract_seniority(html: str) -> str:
    levels = [
        "Entry level",
        "Associate",
        "Mid-Senior level",
        "Director",
        "Executive",
        "Internship",
    ]
    for level in levels:
        if level.lower() in html.lower():
            return level
    return ""


def extract_job_function(html: str) -> str:
    functions = [
        "Engineering",
        "Information Technology",
        "Product Management",
        "Marketing",
        "Sales",
        "Design",
        "Finance",
        "Human Resources",
        "Operations",
        "Consulting",
        "Research",
    ]
    found = [f for f in functions if f.lower() in html.lower()]
    return ", ".join(found) if found else ""


def extract_industries(html: str) -> str:
    m = re.search(r'"industry"\s*:\s*"([^"]+)"', html)
    if m:
        return m.group(1)
    m = re.search(r'"industry"\s*:\s*\[([^\]]+)\]', html)
    if m:
        return clean_html(m.group(1))
    return ""
