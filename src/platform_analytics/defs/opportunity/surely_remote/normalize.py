"""Normalisation assets for the SurelyRemote jobs pipeline.

Transforms raw job data into clean, deduplicated UnifiedJob records.
No scraping.  No persistence.
"""

import dagster as dg

from ..models import UnifiedJob
from ..normalize import dedup_jobs
from .models import SurelyRemoteRawJob
from .utilities import now_utc


def _map_raw_to_unified(raw: SurelyRemoteRawJob) -> UnifiedJob:
    return UnifiedJob(
        source_uid=raw.job_hash,
        title=raw.job_title,
        company=raw.company,
        location_raw=raw.location,
        url=raw.apply_url,
        source="surelyremote",
        scraped_at=now_utc(),
        description_html=raw.description or None,
        description_text=raw.description or None,
        employment_type=raw.employment_type or None,
        seniority=raw.experience or None,
        salary=raw.salary or None,
        posted_at=raw.posted_at or None,
    )


@dg.asset(group_name="surely_remote")
def surelyremote_clean_jobs(
    surelyremote_raw_jobs: list[SurelyRemoteRawJob],
) -> list[UnifiedJob]:
    """Map raw SurelyRemote jobs to UnifiedJob and deduplicate."""
    unified = [_map_raw_to_unified(r) for r in surelyremote_raw_jobs]
    return dedup_jobs(unified)
