"""Normalisation assets for the SurelyRemote jobs pipeline.

Transforms raw job data into clean, deduplicated records.
No scraping.  No persistence.
"""

import dagster as dg

from .models import SurelyRemoteCleanJob, SurelyRemoteRawJob
from .utilities import now_utc


# ---------------------------------------------------------------------------
# Testable core functions (called by the assets below)
# ---------------------------------------------------------------------------

def _map_raw_to_clean(raw: SurelyRemoteRawJob) -> SurelyRemoteCleanJob:
    """Map a raw SurelyRemote job to the clean schema."""
    return SurelyRemoteCleanJob(
        job_id=raw.job_hash,
        title=raw.job_title,
        company=raw.company,
        location=raw.location,
        employment_type=raw.employment_type or None,
        experience=raw.experience or None,
        salary=raw.salary or None,
        description=raw.description or None,
        apply_url=raw.apply_url,
        source="surelyremote",
        posted_at=raw.posted_at or None,
        scraped_at=now_utc(),
    )


def _dedup_jobs(jobs: list[SurelyRemoteCleanJob]) -> list[SurelyRemoteCleanJob]:
    """Deduplicate by job_id and company+title, remove invalid records."""
    seen_ids: set[str] = set()
    seen_ct: set[str] = set()
    clean: list[SurelyRemoteCleanJob] = []

    for job in jobs:
        if not job.title or not job.company:
            continue

        if job.job_id in seen_ids:
            continue

        ct_key = f"{job.company.strip().lower()}|{job.title.strip().lower()}"
        if ct_key in seen_ct:
            continue

        seen_ids.add(job.job_id)
        seen_ct.add(ct_key)
        clean.append(job)
    return clean


# ---------------------------------------------------------------------------
# Assets
# ---------------------------------------------------------------------------

@dg.asset(group_name="surelyremote_jobs")
def surelyremote_mapped_jobs(
    surelyremote_raw_jobs: list[SurelyRemoteRawJob],
) -> list[SurelyRemoteCleanJob]:
    """Map raw SurelyRemote jobs into the common clean schema."""
    return [_map_raw_to_clean(raw) for raw in surelyremote_raw_jobs]


@dg.asset(group_name="surelyremote_jobs")
def surelyremote_clean_jobs(
    surelyremote_mapped_jobs: list[SurelyRemoteCleanJob],
) -> list[SurelyRemoteCleanJob]:
    """Deduplicate and validate mapped jobs into immutable records."""
    return _dedup_jobs(surelyremote_mapped_jobs)
