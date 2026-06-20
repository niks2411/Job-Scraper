"""Persistence assets for the LinkedIn jobs pipeline.

Only saving — no scraping, no parsing.

Currently writes to CSV for validation.  Swap in Supabase / Google
Sheets persistence later by adding new assets here.
"""

import os
from datetime import datetime
import dagster as dg

from .models import CleanJob
from ..shared_persistence import append_to_master_csv


@dg.asset(group_name="linkedin_jobs")
def persist_linkedin_csv(
    linkedin_clean_jobs: list[CleanJob],
) -> None:
    """Append new deduplicated LinkedIn jobs to the shared master CSV file.

    The CSV lands in ``platform-analytics/output/master_jobs.csv``.
    """
    jobs_data = []
    for j in linkedin_clean_jobs:
        # Convert scraped_at to string representation
        scraped_str = ""
        if isinstance(j.scraped_at, datetime):
            scraped_str = j.scraped_at.isoformat()
        elif j.scraped_at:
            scraped_str = str(j.scraped_at)

        jobs_data.append({
            "job_id": j.job_id,
            "title": j.title,
            "company": j.company,
            "location": j.location,
            "employment_type": j.employment_type,
            "experience": j.seniority,  # map LinkedIn seniority to experience
            "salary": j.salary,
            "description": j.description,
            "apply_url": j.url,
            "source": j.source or "linkedin",
            "posted_at": j.posted_at,
            "scraped_at": scraped_str,
        })

    append_to_master_csv(jobs_data, source_name="linkedin")

