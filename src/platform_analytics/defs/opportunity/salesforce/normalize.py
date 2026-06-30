import dagster as dg
from ..models import UnifiedJob
from ..normalize import dedup_jobs
from .models import SalesforceRawJob
from .utilities import now_utc, clean_html_text

def _map_raw_to_unified(raw: SalesforceRawJob) -> UnifiedJob:
    title_clean = clean_html_text(raw.title)
    desc_clean = clean_html_text(raw.description)
    loc_clean = clean_html_text(raw.location)
    
    return UnifiedJob(
        source_uid=raw.job_id,
        title=title_clean,
        company="Salesforce",
        location_raw=loc_clean or "Remote",
        employment_type=raw.employment_type or None,
        seniority=None,
        salary=None,
        description_html=raw.description or None,
        description_text=desc_clean or None,
        url=raw.apply_url,
        source="salesforce",
        posted_at=raw.posted_date or None,
        scraped_at=now_utc()
    )

@dg.asset(group_name="salesforce")
def salesforce_clean_jobs(salesforce_raw_jobs: list[SalesforceRawJob]) -> list[UnifiedJob]:
    """Map raw Salesforce jobs to UnifiedJob and deduplicate."""
    unified = [_map_raw_to_unified(r) for r in salesforce_raw_jobs]
    return dedup_jobs(unified)
