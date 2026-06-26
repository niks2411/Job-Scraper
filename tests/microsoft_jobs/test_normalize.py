from platform_analytics.defs.opportunity.models import UnifiedJob
from platform_analytics.defs.opportunity.microsoft.models import MicrosoftRawJob
from platform_analytics.defs.opportunity.microsoft.normalize import _map_raw_to_unified
from platform_analytics.defs.opportunity.normalize import dedup_jobs
from platform_analytics.defs.opportunity.microsoft.utilities import parse_microsoft_timestamp, get_work_mode, should_keep

def _filter_and_dedup(jobs: list[UnifiedJob]) -> list[UnifiedJob]:
    filtered = []
    for j in jobs:
        mode = get_work_mode(f"{j.location_raw} {j.title}")
        if should_keep(j.location_raw, mode, j.description_text or ""):
            filtered.append(j)
    return dedup_jobs(filtered)

def test_microsoft_timestamp_parsing():
    assert parse_microsoft_timestamp(1782212836) == "2026-06-23"
    assert parse_microsoft_timestamp("1782212836") == "2026-06-23"
    assert parse_microsoft_timestamp("") == ""
    assert parse_microsoft_timestamp("Invalid") == "Invalid"

def test_microsoft_mapping():
    raw = MicrosoftRawJob(
        job_id="1970393556859730",
        title="Snr Applied Scientist <b>Discover</b>",
        company="Microsoft",
        location="India, Telangana, Hyderabad",
        apply_url="https://careers.microsoft.com/careers/job/1970393556859730",
        description="<p>Role overview here...</p>",
        employment_type="Full-Time",
        experience="Applied Sciences - Individual Contributor",
        posted_at="1782212836"
    )
    clean = _map_raw_to_unified(raw)
    assert clean.source_uid == "1970393556859730"
    assert clean.title == "Snr Applied Scientist Discover"
    assert clean.company == "Microsoft"
    assert clean.location_raw == "India, Telangana, Hyderabad"
    assert clean.employment_type == "Full-Time"
    assert clean.seniority == "Applied Sciences - Individual Contributor"
    assert clean.description_text == "Role overview here..."
    assert clean.source == "microsoft_jobs"
    assert clean.posted_at == "2026-06-23"

def test_microsoft_dedup_and_filter():
    jobs = [
        _map_raw_to_unified(MicrosoftRawJob("1", "Developer", "Microsoft", "Remote", "url", "description text")),
        _map_raw_to_unified(MicrosoftRawJob("1", "Developer", "Microsoft", "Remote", "url", "description text")),  # Duplicate ID
        _map_raw_to_unified(MicrosoftRawJob("2", "Developer", "Microsoft", "Remote", "url", "description text")),  # Duplicate Title/Company combo
        _map_raw_to_unified(MicrosoftRawJob("3", "DevOps", "Microsoft", "Redmond, US Only", "url", "description text")),  # Blocked location "US Only"
        _map_raw_to_unified(MicrosoftRawJob("4", "QA", "Microsoft", "Remote", "url", "citizens only description")),  # Blocked description keyword "citizens only"
    ]
    deduped = _filter_and_dedup(jobs)
    assert len(deduped) == 1
    assert deduped[0].source_uid == "1"
