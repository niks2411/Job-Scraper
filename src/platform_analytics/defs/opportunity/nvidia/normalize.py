import dagster as dg
from ..models import UnifiedJob
from ..normalize import dedup_jobs
from .models import NvidiaRawJob
from .utilities import now_utc, clean_html_text, parse_workday_posted_on

def _map_raw_to_unified(raw: NvidiaRawJob) -> UnifiedJob:
    title_clean = clean_html_text(raw.title)
    desc_clean = clean_html_text(raw.description)
    loc_clean = clean_html_text(raw.location)
    
    posted_clean = parse_workday_posted_on(raw.posted_on)
    
    return UnifiedJob(
        source_uid=raw.job_id,
        title=title_clean,
        company="NVIDIA",
        location_raw=loc_clean or "Remote",
        employment_type=raw.employment_type or None,
        seniority=None,
        salary=None,
        description_html=raw.description or None,
        description_text=desc_clean or None,
        url=raw.apply_url,
        source="nvidia",
        posted_at=posted_clean or None,
        scraped_at=now_utc()
    )

@dg.asset(group_name="nvidia")
def nvidia_clean_jobs(nvidia_raw_jobs: list[NvidiaRawJob]) -> list[UnifiedJob]:
    """Map raw NVIDIA jobs to UnifiedJob and deduplicate."""
    unified = [_map_raw_to_unified(r) for r in nvidia_raw_jobs]
    return dedup_jobs(unified)
