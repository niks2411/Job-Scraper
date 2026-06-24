from platform_analytics.defs.opportunity.models import UnifiedJob
from platform_analytics.defs.opportunity.remotive.models import RemotiveRawJob
from platform_analytics.defs.opportunity.remotive.normalize import _map_raw_to_unified
from platform_analytics.defs.opportunity.normalize import dedup_jobs

def test_remotive_mapping():
    raw = RemotiveRawJob(
        job_id="123",
        title="Django Developer",
        company="PyCorp",
        location="Remote (India)",
        apply_url="https://remotive.com/jobs/123",
        description="Write python code",
        employment_type="Full-time"
    )
    clean = _map_raw_to_unified(raw)
    assert clean.source_uid == "123"
    assert clean.title == "Django Developer"
    assert clean.company == "PyCorp"
    assert clean.location_raw == "Remote (India)"
    assert clean.source == "remotive"

def test_remotive_dedup():
    jobs = [
        _map_raw_to_unified(RemotiveRawJob("1", "Dev", "Co", "Remote", "url", "desc")),
        _map_raw_to_unified(RemotiveRawJob("1", "Dev", "Co", "Remote", "url", "desc")),
    ]
    assert len(dedup_jobs(jobs)) == 1
