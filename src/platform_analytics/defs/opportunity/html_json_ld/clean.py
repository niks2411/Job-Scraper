"""Cleaning asset for the html_json_ld pipeline.

Sits between normalize (UnifiedJob) and persistence (CleanedJob).
"""

import dagster as dg

from ..clean import clean_job
from ..models import CleanedJob, UnifiedJob


@dg.asset(group_name="html_json_ld")
def html_json_ld_cleaned_jobs(html_json_ld_clean_jobs: list[UnifiedJob]) -> list[CleanedJob]:
    """Clean and parse deduplicated html_json_ld UnifiedJob records into CleanedJob."""
    cleaned: list[CleanedJob] = []
    for job in html_json_ld_clean_jobs:
        result = clean_job(job)
        if result is not None:
            cleaned.append(result)
    return cleaned
