"""Data models for the SurelyRemote jobs pipeline.

Plain dataclasses only — no scraping logic, no Dagster imports.
"""

from dataclasses import dataclass
from datetime import datetime


@dataclass
class SurelyRemoteRawJob:
    """Raw job data extracted from the SurelyRemote API HTML response."""

    job_hash: str
    job_title: str
    company: str
    location: str = "Remote"
    country: str = "India"
    work_mode: str = "Remote"
    employment_type: str = ""
    apply_url: str = ""
    description: str = ""
    salary: str = ""
    posted_at: str = ""
    experience: str = ""
    status: str = "active"


@dataclass(frozen=True)
class SurelyRemoteCleanJob:
    """Final deduplicated, validated, immutable job record."""

    job_id: str
    title: str
    company: str
    location: str
    employment_type: str | None
    experience: str | None
    salary: str | None
    description: str | None
    apply_url: str
    source: str
    posted_at: str | None
    scraped_at: datetime
