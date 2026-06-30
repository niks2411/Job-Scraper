"""Shared cleaning logic for all job source pipelines.

Converts UnifiedJob → CleanedJob with parsed salary, classified remote_type,
normalised employment_type, computed dedup_hash and company_norm.
"""

import hashlib
import re
import uuid

from .description import classify_domain, extract_skills_from_doc, html_to_doc, text_to_doc
from .models import CleanedJob, UnifiedJob

_EMPLOYMENT_TYPE_MAP: dict[str, str] = {
    "FULL_TIME": "Full-time",
    "PART_TIME": "Part-time",
    "CONTRACT": "Contract",
    "INTERNSHIP": "Internship",
    "TEMPORARY": "Temporary",
    "VOLUNTEER": "Volunteer",
    "OTHER": "Other",
}

_CURRENCY_SYMBOLS: dict[str, str] = {
    "₹": "INR",
    "$": "USD",
    "€": "EUR",
    "£": "GBP",
}

_SALARY_PERIOD_PATTERNS: list[tuple[re.Pattern, str]] = [
    (re.compile(r"\b(per\s+year|/\s*yr|annually|annual|p\.?a\.?)\b", re.I), "annual"),
    (re.compile(r"\b(per\s+month|/\s*mo|monthly)\b", re.I), "monthly"),
    (re.compile(r"\b(per\s+hour|/\s*hr|hourly)\b", re.I), "hourly"),
    (re.compile(r"\b(per\s+day|/\s*day|daily)\b", re.I), "daily"),
]

_HYBRID_RE = re.compile(r"\bhybrid\b", re.I)
_REMOTE_RE = re.compile(r"\bremote\b", re.I)


def clean_text(value: str | None) -> str | None:
    if not value:
        return None
    stripped = value.strip()
    return stripped or None


def normalize_employment_type(raw: str | None) -> str | None:
    if not raw:
        return None
    mapped = _EMPLOYMENT_TYPE_MAP.get(raw.strip().upper())
    return mapped if mapped else clean_text(raw)


def parse_salary(
    raw: str | None,
) -> tuple[int | None, int | None, str | None, str | None]:
    """Return (min, max, currency_code, period) parsed from a raw salary string."""
    if not raw or not raw.strip():
        return None, None, None, None

    currency: str | None = None
    for symbol, code in _CURRENCY_SYMBOLS.items():
        if symbol in raw:
            currency = code
            break

    period: str | None = None
    for pattern, label in _SALARY_PERIOD_PATTERNS:
        if pattern.search(raw):
            period = label
            break

    numbers: list[int] = []
    for match in re.finditer(r"[\d,]+(?:\.\d+)?", raw):
        try:
            numbers.append(int(float(match.group().replace(",", ""))))
        except ValueError:
            pass

    if not numbers:
        return None, None, currency, period
    if len(numbers) == 1:
        return numbers[0], numbers[0], currency, period
    return numbers[0], numbers[1], currency, period


def normalize_remote_type(
    employment_type: str | None,
    location_raw: str | None,
    description_text: str | None,
) -> str | None:
    """Classify job as 'remote', 'hybrid', or 'onsite'. Returns None if no signal."""
    combined = " ".join(filter(None, [employment_type, location_raw, description_text]))
    if not combined.strip():
        return None
    if _HYBRID_RE.search(combined):
        return "hybrid"
    if _REMOTE_RE.search(combined):
        return "remote"
    return "onsite"


def compute_company_norm(company: str | None) -> str | None:
    if not company:
        return None
    norm = company.lower().strip()
    norm = re.sub(r"[^\w\s]", "", norm)
    norm = re.sub(r"\s+", " ", norm).strip()
    return norm or None


def compute_dedup_hash(title: str, company: str) -> str:
    """SHA-256 of normalised (title, company) for cross-source dedup detection."""
    key = f"{title.strip().lower()}|{company.strip().lower()}"
    return hashlib.sha256(key.encode()).hexdigest()[:32]


def compute_track_id(source: str, source_uid: str) -> str:
    """Deterministic UUID5 from source+source_uid — stable across re-scrapes."""
    return str(uuid.uuid5(uuid.NAMESPACE_URL, f"{source}:{source_uid}"))


def clean_job(job: UnifiedJob) -> CleanedJob | None:
    """Convert one UnifiedJob to a CleanedJob. Returns None if title or company missing."""
    title = clean_text(job.title)
    company = clean_text(job.company)

    if not title or not company:
        return None

    salary_min, salary_max, salary_currency, salary_period = parse_salary(job.salary)

    doc = html_to_doc(job.description_html) if job.description_html else text_to_doc(job.description_text)

    return CleanedJob(
        source_uid=job.source_uid,
        track_id=compute_track_id(job.source, job.source_uid),
        title=title,
        company=company,
        location_raw=clean_text(job.location_raw),
        url=clean_text(job.url),
        description_html=clean_text(job.description_html),
        description_text=clean_text(job.description_text),
        description_doc={"data": doc} if doc else None,
        employment_type=normalize_employment_type(job.employment_type),
        remote_type=normalize_remote_type(
            job.employment_type, job.location_raw, job.description_text
        ),
        seniority=clean_text(job.seniority),
        company_norm=compute_company_norm(company),
        dedup_hash=compute_dedup_hash(title, company),
        salary_min=salary_min,
        salary_max=salary_max,
        salary_currency=salary_currency,
        salary_period=salary_period,
        salary_raw=clean_text(job.salary),
        skills=extract_skills_from_doc(doc) if doc else [],
        domain=classify_domain(title, doc) if doc else None,
        source=job.source,
        scraped_at=job.scraped_at,
        job_function=clean_text(job.job_function),
        industries=clean_text(job.industries),
        posted_at=job.posted_at,
    )
