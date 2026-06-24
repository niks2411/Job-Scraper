from platform_analytics.defs.opportunity.models import UnifiedJob
from platform_analytics.defs.opportunity.meta.models import MetaRawJob
from platform_analytics.defs.opportunity.meta.normalize import _map_raw_to_unified
from platform_analytics.defs.opportunity.normalize import dedup_jobs
from platform_analytics.defs.opportunity.meta.utilities import parse_iso_date, clean_html_text, get_work_mode, should_keep

def _filter_and_dedup(jobs: list[UnifiedJob]) -> list[UnifiedJob]:
    filtered = []
    for j in jobs:
        mode = get_work_mode(f"{j.location_raw} {j.title}")
        if should_keep(j.location_raw, mode, j.description_text or ""):
            filtered.append(j)
    return dedup_jobs(filtered)

def test_meta_date_parsing():
    assert parse_iso_date("2026-06-22T09:11:00-07:00") == "2026-06-22"
    assert parse_iso_date("2026-04-14") == "2026-04-14"
    assert parse_iso_date("") == ""
    assert parse_iso_date(None) == ""

def test_meta_text_cleaning():
    raw_desc = "<p>Join Meta's <b>Product</b> Team.</p><br/>&nbsp;We build platforms."
    cleaned = clean_html_text(raw_desc)
    assert cleaned == "Join Meta's Product Team. We build platforms."

def test_meta_mapping():
    raw = MetaRawJob(
        job_id="1188008163491214",
        title="Product Marketing Manager",
        company="Meta",
        location="Austin, TX, Menlo Park, CA",
        apply_url="https://www.metacareers.com/profile/job_details/1188008163491214/",
        description="Meta is seeking a Product Marketing Manager to join our team.",
        responsibilities="Lead market assessment internally.&nbsp;",
        qualifications="10+ years of professional experience.",
        employment_type="Full-time",
        date_posted="2026-06-22T09:11:00-07:00",
        valid_through="2026-07-23"
    )
    
    clean = _map_raw_to_unified(raw)
    
    assert clean.source_uid == "1188008163491214"
    assert clean.title == "Product Marketing Manager"
    assert clean.company == "Meta"
    assert clean.location_raw == "Austin, TX, Menlo Park, CA"
    assert clean.employment_type == "Full-time"
    assert clean.seniority is None
    assert clean.salary is None
    assert "seeking a Product Marketing Manager" in clean.description_text
    assert "Responsibilities:\nLead market assessment internally." in clean.description_text
    assert "Qualifications:\n10+ years of professional experience." in clean.description_text
    assert clean.url == raw.apply_url
    assert clean.source == "meta_jobs"
    assert clean.posted_at == "2026-06-22"

def test_meta_dedup_and_filter():
    jobs = [
        _map_raw_to_unified(MetaRawJob("1", "Engineer", "Meta", "Remote", "url", "description text")),
        _map_raw_to_unified(MetaRawJob("1", "Engineer", "Meta", "Remote", "url", "description text")),  # Duplicate ID
        _map_raw_to_unified(MetaRawJob("2", "Engineer", "Meta", "Remote", "url", "description text")),  # Duplicate Title/Company combo
        _map_raw_to_unified(MetaRawJob("3", "DevOps", "Meta", "London, US Only", "url", "description text")),  # Blocked location "US Only"
        _map_raw_to_unified(MetaRawJob("4", "QA", "Meta", "Remote", "url", "citizens only description")),  # Blocked description keyword "citizens only"
    ]
    deduped = _filter_and_dedup(jobs)
    assert len(deduped) == 1
    assert deduped[0].source_uid == "1"
