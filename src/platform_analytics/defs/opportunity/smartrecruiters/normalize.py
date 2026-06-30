import dagster as dg
from ..models import UnifiedJob
from ..normalize import dedup_jobs
from .models import SmartrecruitersRawJob
from .utilities import now_utc, clean_html_text, should_keep, get_work_mode


def _map_raw_to_unified(raw: SmartrecruitersRawJob) -> UnifiedJob:
    title_clean = clean_html_text(raw.title)
    comp_clean = clean_html_text(raw.company)
    desc_clean = clean_html_text(raw.description)
    loc_clean = clean_html_text(raw.location)
    mode = get_work_mode(f"{loc_clean} {title_clean}")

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
        source="smartrecruiters",
        posted_at=raw.posted_at or None,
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
        ct_key = f"{j.company.strip().lower()}|{j.title.strip().lower()}"
        if ct_key in seen_ct:
            continue
        
        # Additional filter check
        desc_val = j.description or ""
        mode = get_work_mode(f"{j.location} {j.title}")
        if not should_keep(j.location, mode, desc_val):
            continue


@dg.asset(group_name="smartrecruiters")
def smartrecruiters_clean_jobs(smartrecruiters_raw_jobs: list[SmartrecruitersRawJob]) -> list[UnifiedJob]:
    """Map raw jobs to UnifiedJob and deduplicate."""
    unified = []
    for r in smartrecruiters_raw_jobs:
        u = _map_raw_to_unified(r)
        if u.title and u.company:
            # Apply filtering
            mode = get_work_mode(f"{u.location_raw} {u.title}")
            if should_keep(u.location_raw, mode, u.description_text or ""):
                unified.append(u)
    return dedup_jobs(unified)
