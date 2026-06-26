from datetime import datetime, timezone, timedelta
from dagster import build_asset_context
from platform_analytics.defs.opportunity.models import UnifiedJob
from platform_analytics.defs.opportunity.salesforce.models import SalesforceRawJob
from platform_analytics.defs.opportunity.salesforce.normalize import _map_raw_to_unified
from platform_analytics.defs.opportunity.normalize import dedup_jobs
from platform_analytics.defs.opportunity.salesforce.utilities import (
    clean_html_text,
    posted_within_days,
    generate_job_hash,
    calculate_score,
    get_work_mode,
)

def test_clean_html_text():
    assert clean_html_text("<p>Salesforce <b>Developer</b></p>") == "Salesforce Developer"
    assert clean_html_text("Hello&nbsp;World") == "Hello World"
    assert clean_html_text(None) == ""

def test_posted_within_days():
    today_str = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    assert posted_within_days(today_str, 30) is True

    past_29_days = (datetime.now(timezone.utc) - timedelta(days=29)).strftime("%Y-%m-%d")
    assert posted_within_days(past_29_days, 30) is True

    past_31_days = (datetime.now(timezone.utc) - timedelta(days=31)).strftime("%Y-%m-%d")
    assert posted_within_days(past_31_days, 30) is False

    assert posted_within_days("invalid-date", 30) is False
    assert posted_within_days(None, 30) is False

def test_generate_job_hash():
    url = "https://salesforce.com/job/1"
    job_id = "REQ-1"
    h = generate_job_hash(url, job_id)
    assert len(h) == 64
    assert h == generate_job_hash(url, job_id)

def test_calculate_score():
    # India (+50) + Software/Developer/Engineer (+20) = 70
    assert calculate_score("Software Engineer", "Hyderabad, India", "", []) == 70

    # Remote (+30) + AI (+25) + Developer (+20) = 75
    # Word boundary check: "AI" is a word
    assert calculate_score("AI Developer", "San Francisco, CA", "Remote", []) == 75
    # XML Specialist does not trigger ML or AI
    assert calculate_score("XML Specialist", "USA", "Remote", []) == 30

    # India (+50) + Remote (+30) + Software Engineer (+20) + AI (+25) + Data (+15) = 140
    assert calculate_score("AI Data Engineer", "Remote", "Remote", ["India"]) == 140

    # Intern (+10)
    assert calculate_score("Sales Intern", "USA", "", []) == 10

def test_get_work_mode():
    assert get_work_mode("Remote location") == "Remote"
    assert get_work_mode("Hybrid work model") == "Hybrid"
    assert get_work_mode("Onsite, San Francisco") == "Onsite"

def test_map_raw_to_unified():
    raw = SalesforceRawJob(
        job_id="REQ-123",
        title="<b>Senior</b> AI Engineer",
        description="<p>Job description here</p>",
        location="India, Bangalore",
        countries=["India"],
        regions=["Karnataka"],
        employment_type="Full-Time",
        remote_type="Remote",
        posted_date="2026-06-20",
        apply_url="https://salesforce.com/careers/REQ-123"
    )
    clean = _map_raw_to_unified(raw)
    assert clean.source_uid == "REQ-123"
    assert clean.title == "Senior AI Engineer"
    assert clean.company == "Salesforce"
    assert clean.location_raw == "India, Bangalore"
    assert clean.employment_type == "Full-Time"
    assert clean.description_text == "Job description here"
    assert clean.url == "https://salesforce.com/careers/REQ-123"
    assert clean.source == "salesforce"
    assert clean.posted_at == "2026-06-20"
    

