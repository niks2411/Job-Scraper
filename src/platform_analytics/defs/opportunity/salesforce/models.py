"""Data models for the Salesforce jobs pipeline."""
from dataclasses import dataclass, field
from datetime import datetime

@dataclass
class SalesforceRawJob:
    job_id: str
    title: str
    description: str
    location: str
    countries: list[str] = field(default_factory=list)
    regions: list[str] = field(default_factory=list)
    employment_type: str = ""
    remote_type: str = ""
    posted_date: str = ""
    apply_url: str = ""

@dataclass(frozen=True)
class SalesforceCleanJob:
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
