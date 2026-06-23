"""Cleaning asset for the LinkedIn pipeline.

Sits between normalize (UnifiedJob) and persistence (CleanedJob).
No scraping. No database writes.
"""

import json

import dagster as dg

from ..clean import clean_job
from ..models import CleanedJob, UnifiedJob


@dg.asset(group_name="linkedin")
def linkedin_cleaned_jobs(linkedin_clean_jobs: list[UnifiedJob]) -> list[CleanedJob]:
    """Clean and parse deduplicated LinkedIn UnifiedJob records into CleanedJob."""
    cleaned: list[CleanedJob] = []
    skipped = 0

    for job in linkedin_clean_jobs:
        result = clean_job(job)
        if result is None:
            skipped += 1
        else:
            cleaned.append(result)

    rows = []
    for j in cleaned:
        desc = j.description_text or ""
        rows.append(
            {
                "source_uid": j.source_uid,
                "title": j.title,
                "company": j.company,
                "company_norm": j.company_norm,
                "location_raw": j.location_raw,
                "remote_type": j.remote_type,
                "employment_type": j.employment_type,
                "seniority": j.seniority,
                "salary_min": j.salary_min,
                "salary_max": j.salary_max,
                "salary_currency": j.salary_currency,
                "salary_period": j.salary_period,
                "salary_raw": j.salary_raw,
                "dedup_hash": j.dedup_hash,
                "source": j.source,
                "url": j.url,
                "description": (desc[:200] + " [...]") if len(desc) > 200 else desc,
            }
        )

    print(f"\n{'=' * 60}")
    print(f"[clean:linkedin] {len(cleaned)} cleaned  |  {skipped} skipped")
    print(f"{'=' * 60}")
    print(json.dumps(rows, indent=2, ensure_ascii=False))

    return cleaned
