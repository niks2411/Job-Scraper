from platform_analytics.defs.opportunity.models import UnifiedJob
from platform_analytics.defs.opportunity.arbeitnow.models import ArbeitnowRawJob
from platform_analytics.defs.opportunity.arbeitnow.normalize import _map_raw_to_unified
from platform_analytics.defs.opportunity.normalize import dedup_jobs

def test_arbeitnow_mapping():
    raw = ArbeitnowRawJob(
        job_id="berlin-python-sde",
        title="SDE Berlin",
        company="TechHQ",
        location="Berlin",
        apply_url="https://arbeitnow.com/jobs/berlin-python-sde",
        description="Fun role",
        employment_type="full-time"
    )
    clean = _map_raw_to_unified(raw)
    assert clean.source_uid == "berlin-python-sde"
    assert clean.title == "SDE Berlin"
    assert clean.company == "TechHQ"
    assert clean.location_raw == "Berlin"
    assert clean.source == "arbeitnow"
