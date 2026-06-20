"""Data models for the LinkedIn jobs pipeline.

Plain dataclasses only — no scraping logic, no Dagster imports.
"""

from dataclasses import dataclass
from datetime import datetime


@dataclass
class JobSearchConfig:
    """Search parameters for a single LinkedIn role query."""

    keyword: str
    location: str
    experience_level: int = 0
    job_type: str = "F"
    date_posted: str = "r86400"
    max_jobs: int = 100
    chunk_size: int = 25


@dataclass
class JobCard:
    """Basic job info extracted from a LinkedIn search results page."""

    title: str
    company: str
    location: str
    url: str
    posted_date: str | None = None
    search_keyword: str = ""
    search_location: str = ""


@dataclass
class JobDetails:
    """Enriched job info extracted from an individual job detail page."""

    job_id: str
    title: str
    company: str
    location: str
    url: str
    description: str
    employment_type: str | None = None
    posted_at: str | None = None
    applicants: str | None = None
    salary: str | None = None
    seniority: str | None = None
    job_function: str | None = None
    industries: str | None = None
    search_keyword: str = ""
    search_location: str = ""
    source: str = "linkedin"
    scraped_at: datetime | None = None


@dataclass(frozen=True)
class CleanJob:
    """Final deduplicated, validated, immutable job record."""

    job_id: str
    title: str
    company: str
    location: str
    url: str
    description: str
    employment_type: str | None
    posted_at: str | None
    applicants: str | None
    salary: str | None
    seniority: str | None
    job_function: str | None
    industries: str | None
    search_keyword: str
    search_location: str
    source: str
    scraped_at: datetime
