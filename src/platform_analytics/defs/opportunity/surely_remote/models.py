"""Data models for the SurelyRemote jobs pipeline.

Plain dataclasses only — no scraping logic, no Dagster imports.
"""

from dataclasses import dataclass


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
