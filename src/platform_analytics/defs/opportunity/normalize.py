"""Normalisation utilities for all job source pipelines."""

from .models import UnifiedJob


def dedup_jobs(jobs: list[UnifiedJob]) -> list[UnifiedJob]:
    """Deduplicate by source_uid and (company, title) pair; drop records missing either."""
    seen_uids: set[str] = set()
    seen_ct: set[str] = set()
    result: list[UnifiedJob] = []

    for job in jobs:
        if not job.title or not job.company:
            continue
        if job.source_uid in seen_uids:
            continue
        ct_key = f"{job.company.strip().lower()}|{job.title.strip().lower()}"
        if ct_key in seen_ct:
            continue
        seen_uids.add(job.source_uid)
        seen_ct.add(ct_key)
        result.append(job)

    return result
