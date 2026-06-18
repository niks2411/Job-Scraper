import os
from datetime import datetime
import dagster as dg

from .models import SurelyRemoteCleanJob
from ..shared_persistence import append_to_master_csv


@dg.asset(group_name="surelyremote_jobs")
def persist_surelyremote_csv(
    surelyremote_clean_jobs: list[SurelyRemoteCleanJob],
) -> None:
    """Append new deduplicated SurelyRemote jobs to the shared master CSV file.

    The CSV lands in ``platform-analytics/output/master_jobs.csv``.
    """
    jobs_data = []
    for j in surelyremote_clean_jobs:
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
            "experience": j.experience,
            "salary": j.salary,
            "description": j.description,
            "apply_url": j.apply_url,
            "source": j.source or "surelyremote",
            "posted_at": j.posted_at,
            "scraped_at": scraped_str,
        })

    append_to_master_csv(jobs_data, source_name="surelyremote")

