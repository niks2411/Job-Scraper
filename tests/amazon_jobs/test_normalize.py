from platform_analytics.defs.opportunity.models import UnifiedJob
from platform_analytics.defs.opportunity.amazon.models import AmazonRawJob
from platform_analytics.defs.opportunity.amazon.normalize import _map_raw_to_unified
from platform_analytics.defs.opportunity.normalize import dedup_jobs
from platform_analytics.defs.opportunity.amazon.utilities import parse_amazon_date, get_work_mode, should_keep

def _filter_and_dedup(jobs: list[UnifiedJob]) -> list[UnifiedJob]:
    filtered = []
    for j in jobs:
        mode = get_work_mode(f"{j.location_raw} {j.title}")
        if should_keep(j.location_raw, mode, j.description_text or ""):
            filtered.append(j)
    return dedup_jobs(filtered)

def test_amazon_date_parsing():
    assert parse_amazon_date("April 23, 2026") == "2026-04-23"
    assert parse_amazon_date("Apr 23, 2026") == "2026-04-23"
    assert parse_amazon_date("December 05, 2025") == "2025-12-05"
    assert parse_amazon_date("Invalid Date") == "Invalid Date"
    assert parse_amazon_date("") == ""

def test_amazon_mapping():
    raw = AmazonRawJob(
        job_id="10401539",
        title="Software Development Engineer II <b>AWS</b>",
        company="ADCI - Karnataka",
        location="Bengaluru, Karnataka, IND",
        apply_url="https://account.amazon.com/jobs/10401539/apply",
        description="<p>AWS Utility Computing...</p>",
        employment_type="full-time",
        experience="Software Development",
        posted_at="April 23, 2026"
    )
    clean = _map_raw_to_unified(raw)
    assert clean.source_uid == "10401539"
    assert clean.title == "Software Development Engineer II AWS"
    assert clean.company == "ADCI - Karnataka"
    assert clean.location_raw == "Bengaluru, Karnataka, IND"
    assert clean.employment_type == "full-time"
    assert clean.seniority == "Software Development"
    assert clean.description_text == "AWS Utility Computing..."
    assert clean.source == "amazon_jobs"
    assert clean.posted_at == "2026-04-23"

def test_amazon_dedup_and_filter():
    jobs = [
        _map_raw_to_unified(AmazonRawJob("1", "Developer", "Amazon", "Remote", "url", "description text")),
        _map_raw_to_unified(AmazonRawJob("1", "Developer", "Amazon", "Remote", "url", "description text")),  # Duplicate ID
        _map_raw_to_unified(AmazonRawJob("2", "Developer", "Amazon", "Remote", "url", "description text")),  # Duplicate Title/Company combo
        _map_raw_to_unified(AmazonRawJob("3", "DevOps", "Amazon", "New York, US Only", "url", "description text")),  # Blocked location "US Only"
        _map_raw_to_unified(AmazonRawJob("4", "QA", "Amazon", "Remote", "url", "citizens only description")),  # Blocked description keyword "citizens only"
    ]
    deduped = _filter_and_dedup(jobs)
    assert len(deduped) == 1
    assert deduped[0].source_uid == "1"
