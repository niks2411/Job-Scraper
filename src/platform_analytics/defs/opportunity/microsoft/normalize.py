import dagster as dg
from ..models import UnifiedJob
from ..normalize import dedup_jobs
from .models import MicrosoftRawJob
from .utilities import now_utc, clean_html_text, should_keep, get_work_mode, parse_microsoft_timestamp


def _map_raw_to_unified(raw: MicrosoftRawJob) -> UnifiedJob:
    title_clean = clean_html_text(raw.title)
    comp_clean = clean_html_text(raw.company)
    desc_clean = clean_html_text(raw.description)
    loc_clean = clean_html_text(raw.location)
    posted_clean = parse_microsoft_timestamp(raw.posted_at)

    return UnifiedJob(
        source_uid=raw.job_id,
        title=title_clean,
        company=comp_clean,
        location_raw=loc_clean or "Remote",
        employment_type=raw.employment_type or None,
        seniority=raw.experience or None,
        salary=raw.salary or None,
        description_html=raw.description or None,
        description_text=desc_clean or None,
        url=raw.apply_url,
        source="microsoft_jobs",
        posted_at=posted_clean or None,
        scraped_at=now_utc()
    )

def _dedup_jobs(jobs: list[UnifiedJob]) -> list[UnifiedJob]:
    seen_ids = set()
    seen_ct = set()
    clean_list = []
    
    for j in jobs:
        if not j.title or not j.company:
            continue
        if j.job_id in seen_ids:
            continue
        
        # Deduplicate on company + title combination
        ct_key = f"{j.company.strip().lower()}|{j.title.strip().lower()}"
        if ct_key in seen_ct:
            continue
        
        desc_val = j.description or ""
        mode = get_work_mode(f"{j.location} {j.title}")
        
        # Apply filters (remote detection and block words)
        if not should_keep(j.location, mode, desc_val):
            continue


@dg.asset(group_name="microsoft")
def microsoft_clean_jobs(microsoft_raw_jobs: list[MicrosoftRawJob]) -> list[UnifiedJob]:
    """Map raw jobs to UnifiedJob and deduplicate."""
    unified = []
    for r in microsoft_raw_jobs:
        u = _map_raw_to_unified(r)
        if u.title and u.company:
            # Apply filtering
            mode = get_work_mode(f"{u.location_raw} {u.title}")
            if should_keep(u.location_raw, mode, u.description_text or ""):
                unified.append(u)
    return dedup_jobs(unified)
