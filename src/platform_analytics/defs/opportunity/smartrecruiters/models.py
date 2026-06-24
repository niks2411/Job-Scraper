"""Data models for the smartrecruiters jobs pipeline."""
from dataclasses import dataclass
from datetime import datetime

@dataclass
class SmartrecruitersRawJob:
    job_id: str
    title: str
    company: str
    location: str
    apply_url: str
    description: str
    employment_type: str = ""
    experience: str = ""
    salary: str = ""
    posted_at: str = ""

@dataclass(frozen=True)
class SmartrecruitersCleanJob:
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
