"""Cleaning asset for the adzuna pipeline.

Sits between normalize (UnifiedJob) and persistence (CleanedJob).
"""

import dagster as dg

from ..clean import clean_job
from ..models import CleanedJob, UnifiedJob


@dg.asset(group_name="adzuna")
def adzuna_cleaned_jobs(adzuna_clean_jobs: list[UnifiedJob]) -> list[CleanedJob]:
    """Clean and parse deduplicated adzuna UnifiedJob records into CleanedJob."""
    cleaned: list[CleanedJob] = []
    for job in adzuna_clean_jobs:
        result = clean_job(job)
        if result is not None:
            cleaned.append(result)
    return cleaned
