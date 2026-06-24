"""Cleaning asset for the remotive pipeline.

Sits between normalize (UnifiedJob) and persistence (CleanedJob).
"""

import dagster as dg

from ..clean import clean_job
from ..models import CleanedJob, UnifiedJob


@dg.asset(group_name="remotive")
def remotive_cleaned_jobs(remotive_clean_jobs: list[UnifiedJob]) -> list[CleanedJob]:
    """Clean and parse deduplicated remotive UnifiedJob records into CleanedJob."""
    cleaned: list[CleanedJob] = []
    for job in remotive_clean_jobs:
        result = clean_job(job)
        if result is not None:
            cleaned.append(result)
    return cleaned
