import dagster as dg
from ..models import UnifiedJob
from ..normalize import dedup_jobs
from .models import MetaRawJob
from .utilities import now_utc, clean_html_text, should_keep, get_work_mode, parse_iso_date


def _map_raw_to_unified(raw: MetaRawJob) -> UnifiedJob:
    title_clean = clean_html_text(raw.title)
    comp_clean = clean_html_text(raw.company)
    loc_clean = clean_html_text(raw.location)
    posted_clean = parse_iso_date(raw.date_posted)
    
    # Format and combine description parts
    desc_clean = clean_html_text(raw.description)
    resp_clean = clean_html_text(raw.responsibilities)
    qual_clean = clean_html_text(raw.qualifications)
    
    desc_parts = []
    if desc_clean:
        desc_parts.append(desc_clean)
    if resp_clean:
        desc_parts.append("Responsibilities:\n" + resp_clean)
    if qual_clean:
        desc_parts.append("Qualifications:\n" + qual_clean)

    full_desc = "\n\n".join(desc_parts)

    # Build combined HTML preserving semantic sections for structured parsing
    html_parts = []
    if raw.description:
        html_parts.append(raw.description)
    if raw.responsibilities:
        html_parts.append(f"<h3>Responsibilities</h3>{raw.responsibilities}")
    if raw.qualifications:
        html_parts.append(f"<h3>Qualifications</h3>{raw.qualifications}")
    combined_html = "".join(html_parts)

    return UnifiedJob(
        source_uid=raw.job_id,
        title=title_clean,
        company=comp_clean,
        location_raw=loc_clean or "Remote",
        employment_type=raw.employment_type or None,
        seniority=None,
        salary=None,
        description_html=combined_html or None,
        description_text=full_desc or None,
        url=raw.apply_url,
        source="meta_jobs",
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
        
        # Apply filters (remote check and block keywords)
        if not should_keep(j.location, mode, desc_val):
            continue
            
        seen_ids.add(j.job_id)
        seen_ct.add(ct_key)
        clean_list.append(j)
        
    return clean_list


@dg.asset(group_name="meta")
def meta_clean_jobs(meta_raw_jobs: list[MetaRawJob]) -> list[UnifiedJob]:
    """Map raw jobs to UnifiedJob and deduplicate."""
    unified = []
    for r in meta_raw_jobs:
        u = _map_raw_to_unified(r)
        if u.title and u.company:
            # Apply filtering
            mode = get_work_mode(f"{u.location_raw} {u.title}")
            if should_keep(u.location_raw, mode, u.description_text or ""):
                unified.append(u)
    return dedup_jobs(unified)
