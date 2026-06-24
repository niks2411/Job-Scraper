from platform_analytics.defs.opportunity.models import UnifiedJob
from platform_analytics.defs.opportunity.icims.models import IcimsRawJob
from platform_analytics.defs.opportunity.icims.normalize import _map_raw_to_unified
from platform_analytics.defs.opportunity.normalize import dedup_jobs

def test_icims_mapping():
    raw = IcimsRawJob(
        job_id="6525",
        title="Events Marketing Specialist",
        company="iCIMS Talent Acquisition",
        location="Holmdel, New Jersey",
        apply_url="https://careers-customer0.icims.com/jobs/6525/login",
        description="Event planning and execution",
        employment_type="FULL_TIME",
        posted_at="2026-06-17T15:57:00+0000"
    )
    clean = _map_raw_to_unified(raw)
    assert clean.source_uid == "6525"
    assert clean.title == "Events Marketing Specialist"
    assert clean.company == "iCIMS Talent Acquisition"
    assert clean.location_raw == "Holmdel, New Jersey"
    assert clean.employment_type == "FULL_TIME"
    assert clean.source == "icims"

def test_icims_dedup():
    jobs = [
        _map_raw_to_unified(IcimsRawJob("1", "Dev", "Co", "Remote", "url", "desc")),
        _map_raw_to_unified(IcimsRawJob("1", "Dev", "Co", "Remote", "url", "desc")),
        _map_raw_to_unified(IcimsRawJob("2", "Dev", "Co", "Remote", "url", "desc")),  # duplicate company|title key
        _map_raw_to_unified(IcimsRawJob("3", "Dev", "Co", "US Only", "url", "desc")),  # US only location (filtered out)
    ]
    deduped = dedup_jobs(jobs)
    assert len(deduped) == 1
    assert deduped[0].source_uid == "1"
