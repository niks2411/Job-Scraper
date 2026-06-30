"""Shared data models for the opportunity (job board) pipelines.

Every scraper normalises its output to UnifiedJob before persistence.
The clean step further refines UnifiedJob into CleanedJob.
"""

from dataclasses import dataclass, field
from datetime import datetime


@dataclass(frozen=True)
class UnifiedJob:
    """Raw-normalised job record produced by every source pipeline."""

    source_uid: str
    title: str
    company: str
    location_raw: str
    url: str
    source: str
    scraped_at: datetime
    description_html: str | None = None
    description_text: str | None = None
    employment_type: str | None = None
    seniority: str | None = None
    salary: str | None = None
    # LinkedIn-specific extras — stored in raw_job payload, not in job table
    job_function: str | None = None
    industries: str | None = None
    posted_at: str | None = None


@dataclass(frozen=True)
class CleanedJob:
    """Parsed, cleaned job record ready for the job table.

    Differences from UnifiedJob:
      - salary split into salary_min / salary_max / salary_currency / salary_period
      - employment_type normalised to human-readable form (e.g. Full-time)
      - remote_type classified as 'onsite' / 'hybrid' / 'remote'
      - company_norm: lowercase+stripped for matching
      - dedup_hash: SHA-256 of (title, company) for cross-source dedup
      - skills: extracted keyword list (empty by default; place-resolution TBD)
      - all text fields stripped; empty strings collapsed to None
    """

    source_uid: str
    title: str
    company: str
    source: str
    scraped_at: datetime
    track_id: str | None = None
    location_raw: str | None = None
    url: str | None = None
    description_html: str | None = None
    description_text: str | None = None
    employment_type: str | None = None
    remote_type: str | None = None
    seniority: str | None = None
    company_norm: str | None = None
    dedup_hash: str | None = None
    salary_min: int | None = None
    salary_max: int | None = None
    salary_currency: str | None = None
    salary_period: str | None = None
    salary_raw: str | None = None
    skills: list[str] = field(default_factory=list)
    # Populated by the resolve_places step; empty until then
    place_ids: list[int] = field(default_factory=list)
    country_codes: list[str] = field(default_factory=list)
    remote_scope_place_ids: list[int] = field(default_factory=list)
    # Structured description — {"data": [...blocks...]} for extensibility
    description_doc: dict | None = None
    # Inferred job domain (engineering / data / product / sales / ...)
    domain: str | None = None
    # LinkedIn-specific extras — carried for raw_job payload writes
    job_function: str | None = None
    industries: str | None = None
    posted_at: str | None = None
