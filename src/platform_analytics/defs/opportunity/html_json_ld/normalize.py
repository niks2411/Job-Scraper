import dagster as dg
from ..models import UnifiedJob
from ..normalize import dedup_jobs
from .models import HtmlJsonLdRawJob
from .utilities import now_utc, clean_html_text, should_keep, get_work_mode

def _map_raw_to_unified(raw: HtmlJsonLdRawJob) -> UnifiedJob:
    title_clean = clean_html_text(raw.title)
    comp_clean = clean_html_text(raw.company)
    desc_clean = clean_html_text(raw.description)
    loc_clean = clean_html_text(raw.location)

    return UnifiedJob(
        source_uid=raw.job_id,
        title=title_clean,
        company=comp_clean,
        location_raw=loc_clean or "Remote",
        url=raw.apply_url,
        source="html_json_ld",
        posted_at=raw.posted_at or None,
        scraped_at=now_utc(),
        description_html=raw.description or None,
        description_text=desc_clean or None,
        employment_type=raw.employment_type or None,
        seniority=raw.experience or None,
        salary=raw.salary or None
    )

@dg.asset(group_name="html_json_ld")
def html_json_ld_clean_jobs(html_json_ld_raw_jobs: list[HtmlJsonLdRawJob]) -> list[UnifiedJob]:
    """Map raw HTML JSON-LD jobs to UnifiedJob and deduplicate."""
    unified = []
    for r in html_json_ld_raw_jobs:
        u = _map_raw_to_unified(r)
        if u.title and u.company:
            # Apply filtering
            mode = get_work_mode(f"{u.location_raw} {u.title}")
            if should_keep(u.location_raw, mode, u.description_text or ""):
                unified.append(u)
    return dedup_jobs(unified)
