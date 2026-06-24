from platform_analytics.defs.opportunity.models import UnifiedJob
from platform_analytics.defs.opportunity.adzuna.models import AdzunaRawJob
from platform_analytics.defs.opportunity.adzuna.normalize import _map_raw_to_unified
from platform_analytics.defs.opportunity.normalize import dedup_jobs

def test_adzuna_mapping():
    raw = AdzunaRawJob(
        job_id="adz-888",
        title="React Lead",
        company="WebCorp",
        location="Bangalore",
        apply_url="https://adzuna.com/details/888",
        description="Lead React team",
        salary="10L - 15L"
    )
    clean = _map_raw_to_unified(raw)
    assert clean.source_uid == "adz-888"
    assert clean.title == "React Lead"
    assert clean.company == "WebCorp"
    assert clean.location_raw == "Bangalore"
    assert clean.salary == "10L - 15L"
    assert clean.source == "adzuna"
