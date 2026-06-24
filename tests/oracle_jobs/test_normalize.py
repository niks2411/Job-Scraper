from platform_analytics.defs.opportunity.models import UnifiedJob
from platform_analytics.defs.opportunity.oracle.models import OracleRawJob
from platform_analytics.defs.opportunity.oracle.normalize import _map_raw_to_unified
from platform_analytics.defs.opportunity.normalize import dedup_jobs
from platform_analytics.defs.opportunity.oracle.utilities import get_work_mode, should_keep

def _filter_and_dedup(jobs: list[UnifiedJob]) -> list[UnifiedJob]:
    filtered = []
    for j in jobs:
        mode = get_work_mode(f"{j.location_raw} {j.title}")
        if should_keep(j.location_raw, mode, j.description_text or ""):
            filtered.append(j)
    return dedup_jobs(filtered)

def test_oracle_mapping():
    raw = OracleRawJob(
        job_id="210628594",
        title="Associate Banker <b>Long Beach</b>",
        company="JPMorgan Chase & Co.",
        location="Long Beach, CA, United States",
        apply_url="https://jpmc.fa.oraclecloud.com/hcmUI/CandidateExperience/en/sites/CX_1001/requisitions/preview/210628594",
        description="<p>Role responsibilities here...</p>",
        employment_type="Regular",
        experience="Undergraduate",
        posted_at="2026-06-19"
    )
    clean = _map_raw_to_unified(raw)
    assert clean.source_uid == "210628594"
    assert clean.title == "Associate Banker Long Beach"
    assert clean.company == "JPMorgan Chase & Co."
    assert clean.location_raw == "Long Beach, CA, United States"
    assert clean.employment_type == "Regular"
    assert clean.seniority == "Undergraduate"
    assert clean.description_text == "Role responsibilities here..."
    assert clean.source == "oracle"
    assert clean.posted_at == "2026-06-19"

def test_oracle_dedup():
    jobs = [
        _map_raw_to_unified(OracleRawJob("1", "Developer", "JPMC", "Remote", "url", "description text")),
        _map_raw_to_unified(OracleRawJob("1", "Developer", "JPMC", "Remote", "url", "description text")), # Duplicate ID
        _map_raw_to_unified(OracleRawJob("2", "Developer", "JPMC", "Remote", "url", "description text")), # Duplicate Title/Company combo
        _map_raw_to_unified(OracleRawJob("3", "Dev Ops", "JPMC", "New York, US Only", "url", "description text")), # Blocked keyword "US Only" in location
        _map_raw_to_unified(OracleRawJob("4", "QA", "JPMC", "Remote", "url", "citizens only info")), # Blocked keyword "citizens only" in description
    ]
    deduped = _filter_and_dedup(jobs)
    assert len(deduped) == 1
    assert deduped[0].source_uid == "1"
