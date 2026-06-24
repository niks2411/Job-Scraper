"""Tests for LinkedIn job normalisation and deduplication."""

import pytest
from datetime import datetime, timezone

from platform_analytics.defs.opportunity.models import UnifiedJob
from platform_analytics.defs.opportunity.normalize import dedup_jobs
from platform_analytics.defs.opportunity.linkedin.models import JobDetails
from platform_analytics.defs.opportunity.linkedin.normalize import _to_unified

def _clean_and_dedup(details: list[JobDetails]) -> list[UnifiedJob]:
    unified = [_to_unified(d) for d in details if d.title and d.company]
    return dedup_jobs(unified)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _make_detail(**overrides) -> JobDetails:
    """Create a ``JobDetails`` with sensible defaults, overridable."""
    defaults = {
        "job_id": "100",
        "title": "Software Engineer",
        "company": "Google",
        "location": "Bengaluru",
        "url": "https://linkedin.com/jobs/view/se-at-google-100",
        "description": "Build things.",
        "employment_type": "FULL_TIME",
        "posted_at": "2026-06-15",
        "applicants": "42 applicants",
        "salary": "$120,000 - $180,000",
        "seniority": "Entry level",
        "job_function": "Engineering",
        "industries": "Technology",
        "search_keyword": "Software Engineer",
        "search_location": "India",
        "source": "linkedin",
        "scraped_at": datetime(2026, 6, 15, tzinfo=timezone.utc),
    }
    defaults.update(overrides)
    return JobDetails(**defaults)


# ---------------------------------------------------------------------------
# Deduplication
# ---------------------------------------------------------------------------

def test_dedup_by_url():
    """Jobs with identical URLs should be deduplicated."""
    jobs = [
        _make_detail(job_id="1", title="Engineer", url="https://linkedin.com/jobs/view/x-1"),
        _make_detail(job_id="2", title="Engineer", url="https://linkedin.com/jobs/view/x-1"),
        _make_detail(job_id="3", title="Analyst", url="https://linkedin.com/jobs/view/x-3"),
    ]
    result = _clean_and_dedup(jobs)
    assert len(result) == 2
    assert result[0].source_uid == "1"
    assert result[1].source_uid == "3"


def test_dedup_by_job_id_when_url_empty():
    """When URL is empty, fall back to job_id for dedup."""
    jobs = [
        _make_detail(job_id="42", title="Engineer", url=""),
        _make_detail(job_id="42", title="Engineer", url=""),
        _make_detail(job_id="99", title="Analyst", url=""),
    ]
    result = _clean_and_dedup(jobs)
    assert len(result) == 2


def test_dedup_preserves_order():
    """The first occurrence of each key should be kept."""
    jobs = [
        _make_detail(job_id="A", title="First", url="https://x.com/a"),
        _make_detail(job_id="B", title="Second", url="https://x.com/b"),
        _make_detail(job_id="A", title="Duplicate", url="https://x.com/a"),
    ]
    result = _clean_and_dedup(jobs)
    assert len(result) == 2
    assert result[0].title == "First"
    assert result[1].title == "Second"


# ---------------------------------------------------------------------------
# Validation / filtering
# ---------------------------------------------------------------------------

def test_removes_missing_title():
    jobs = [
        _make_detail(title="", company="Google"),
        _make_detail(title="Valid", company="Meta"),
    ]
    result = _clean_and_dedup(jobs)
    assert len(result) == 1
    assert result[0].title == "Valid"


def test_removes_missing_company():
    jobs = [
        _make_detail(title="Engineer", company=""),
        _make_detail(title="Engineer", company="Amazon"),
    ]
    result = _clean_and_dedup(jobs)
    assert len(result) == 1
    assert result[0].company == "Amazon"


def test_removes_missing_both():
    jobs = [_make_detail(title="", company="")]
    result = _clean_and_dedup(jobs)
    assert result == []


# ---------------------------------------------------------------------------
# CleanJob immutability
# ---------------------------------------------------------------------------

def test_clean_job_is_frozen():
    jobs = [_make_detail()]
    result = _clean_and_dedup(jobs)
    assert len(result) == 1

    with pytest.raises(AttributeError):
        result[0].title = "Modified"  # type: ignore[misc]


# ---------------------------------------------------------------------------
# Company + title dedup (catches location-spam)
# ---------------------------------------------------------------------------

def test_dedup_by_company_title():
    """Same company + same title across different locations = one result."""
    jobs = [
        _make_detail(job_id="1", title="Frontend Developer", company="Scoutit",
                     location="Bengaluru East", url="https://x.com/1"),
        _make_detail(job_id="2", title="Frontend Developer", company="Scoutit",
                     location="Bengaluru West", url="https://x.com/2"),
        _make_detail(job_id="3", title="Frontend Developer", company="Scoutit",
                     location="Bengaluru North", url="https://x.com/3"),
        _make_detail(job_id="4", title="Backend Developer", company="Scoutit",
                     location="Bengaluru", url="https://x.com/4"),
    ]
    result = _clean_and_dedup(jobs)
    assert len(result) == 2
    assert result[0].title == "Frontend Developer"
    assert result[1].title == "Backend Developer"


# ---------------------------------------------------------------------------
# Empty input
# ---------------------------------------------------------------------------

def test_empty_input():
    assert _clean_and_dedup([]) == []
