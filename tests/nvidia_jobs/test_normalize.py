from datetime import datetime, timezone, timedelta
from dagster import build_asset_context
from platform_analytics.defs.opportunity.models import UnifiedJob
from platform_analytics.defs.opportunity.nvidia.models import NvidiaRawJob
from platform_analytics.defs.opportunity.nvidia.normalize import _map_raw_to_unified
from platform_analytics.defs.opportunity.normalize import dedup_jobs
from platform_analytics.defs.opportunity.nvidia.utilities import (
    clean_html_text,
    get_work_mode,
    generate_job_hash,
    parse_workday_posted_on,
    calculate_score,
    STATS,
)

def test_clean_html_text():
    assert clean_html_text("<p>NVIDIA <b>Engineer</b></p>") == "NVIDIA Engineer"
    assert clean_html_text("Hello&nbsp;World") == "Hello World"
    assert clean_html_text(None) == ""

def test_get_work_mode():
    assert get_work_mode("Remote position") == "Remote"
    assert get_work_mode("Hybrid work environment") == "Hybrid"
    assert get_work_mode("Onsite in Santa Clara") == "Onsite"

def test_generate_job_hash():
    h = generate_job_hash("JR2017470")
    assert len(h) == 64
    assert h == generate_job_hash("JR2017470")

def test_parse_workday_posted_on():
    today = datetime.now(timezone.utc).date()
    assert parse_workday_posted_on("Posted Today") == today.strftime("%Y-%m-%d")
    assert parse_workday_posted_on("Posted Yesterday") == (today - timedelta(days=1)).strftime("%Y-%m-%d")
    assert parse_workday_posted_on("Posted 5 Days Ago") == (today - timedelta(days=5)).strftime("%Y-%m-%d")
    assert parse_workday_posted_on("Posted 30+ Days Ago") == (today - timedelta(days=30)).strftime("%Y-%m-%d")
    assert parse_workday_posted_on("invalid-date") == ""

def test_calculate_score():
    # India (+50) + Software Engineer (+20) = 70
    assert calculate_score("Software Engineer", "Bangalore, India") == 70

    # India (+50) + Remote (+30) + Software Developer (+20) + AI (+25) = 125
    assert calculate_score("AI Software Developer", "Remote, India") == 125


    # ML (+25) + Data (+15) + Intern (+10) = 50
    assert calculate_score("Data ML Intern", "Santa Clara, CA") == 50

    # Test word boundary for AI: "Maintain" has "ai" but shouldn't trigger
    assert calculate_score("Maintenance Engineer", "USA") == 0


def test_map_raw_to_unified():
    raw = NvidiaRawJob(
        job_id="JR12345",
        title="Senior AI Software Engineer",
        description="<p>Job description details</p>",
        location="Bangalore, India",
        country="India",
        employment_type="Full time",
        apply_url="https://nvidia.wd5.myworkdayjobs.com/NVIDIAExternalCareerSite/job/JR12345",
        posted_on="Posted Today"
    )
    clean = _map_raw_to_unified(raw)
    assert clean.source_uid == "JR12345"
    assert clean.title == "Senior AI Software Engineer"
    assert clean.company == "NVIDIA"
    assert clean.location_raw == "Bangalore, India"
    assert clean.employment_type == "Full time"
    assert clean.description_text == "Job description details"
    assert clean.url == "https://nvidia.wd5.myworkdayjobs.com/NVIDIAExternalCareerSite/job/JR12345"
    assert clean.source == "nvidia"
    today_str = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    assert clean.posted_at == today_str
    # India (+50) + Software Engineer (+20) + AI (+25) = 95
    

