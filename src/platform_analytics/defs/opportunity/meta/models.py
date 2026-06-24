"""Data models for the meta jobs scraping pipeline."""
from dataclasses import dataclass
from datetime import datetime

@dataclass
class MetaRawJob:
    job_id: str
    title: str
    company: str
    location: str
    apply_url: str
    description: str
    responsibilities: str = ""
    qualifications: str = ""
    employment_type: str = ""
    date_posted: str = ""
    valid_through: str = ""

@dataclass(frozen=True)
class MetaCleanJob:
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
