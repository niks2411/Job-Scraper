from platform_analytics.defs.opportunity.models import UnifiedJob
from platform_analytics.defs.opportunity.teamtailor.models import TeamtailorRawJob
from platform_analytics.defs.opportunity.teamtailor.normalize import _map_raw_to_unified
from platform_analytics.defs.opportunity.normalize import dedup_jobs

def test_teamtailor_mapping():
    raw = TeamtailorRawJob(
        job_id="tt-123",
        title="AI Engineer",
        company="Teamtailor",
        location="Stockholm, Sweden",
        apply_url="https://career.teamtailor.com/jobs/123",
        description="Build cool agents",
        employment_type="remote",
        posted_at="Mon, 18 May 2026 11:56:18 +0200"
    )
    clean = _map_raw_to_unified(raw)
    assert clean.source_uid == "tt-123"
    assert clean.title == "AI Engineer"
    assert clean.company == "Teamtailor"
    assert clean.location_raw == "Stockholm, Sweden"
    assert clean.employment_type == "remote"
    assert clean.source == "teamtailor"

def test_teamtailor_dedup():
    jobs = [
        _map_raw_to_unified(TeamtailorRawJob("tt-1", "Dev", "Co", "Remote", "url", "desc")),
        _map_raw_to_unified(TeamtailorRawJob("tt-1", "Dev", "Co", "Remote", "url", "desc")),
        _map_raw_to_unified(TeamtailorRawJob("tt-2", "Dev", "Co", "Remote", "url", "desc")),  # duplicate company|title key
        _map_raw_to_unified(TeamtailorRawJob("tt-3", "Dev", "Co", "US Only", "url", "desc")),  # US only location (filtered out)
    ]
    deduped = dedup_jobs(jobs)
    assert len(deduped) == 1
    assert deduped[0].source_uid == "tt-1"
