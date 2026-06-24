"""Data models for the NVIDIA jobs pipeline."""
from dataclasses import dataclass
from datetime import datetime

@dataclass
class NvidiaRawJob:
    job_id: str
    title: str
    description: str
    location: str
    country: str = ""
    employment_type: str = ""
    apply_url: str = ""
    posted_on: str = ""

@dataclass(frozen=True)
class NvidiaCleanJob:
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
    score: int = 0
    job_hash: str = ""
