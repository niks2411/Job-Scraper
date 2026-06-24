"""Tests for SurelyRemote job normalisation and deduplication."""

import pytest
from datetime import datetime, timezone

from platform_analytics.defs.opportunity.models import UnifiedJob
from platform_analytics.defs.opportunity.normalize import dedup_jobs
from platform_analytics.defs.opportunity.surely_remote.models import SurelyRemoteRawJob
from platform_analytics.defs.opportunity.surely_remote.normalize import _map_raw_to_unified


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _make_unified(**overrides) -> UnifiedJob:
    defaults = {
        "source_uid": "SR100",
        "title": "Python Developer",
        "company": "TestCo",
        "location_raw": "Remote",
        "employment_type": None,
        "seniority": None,
        "salary": None,
        "description_text": None,
        "url": "https://jobs.surelyremote.com/job/view/SR100",
        "source": "surelyremote",
        "posted_at": None,
        "scraped_at": datetime(2026, 6, 18, tzinfo=timezone.utc),
    }
    defaults.update(overrides)
    return UnifiedJob(**defaults)


# ---------------------------------------------------------------------------
# Mapping tests
# ---------------------------------------------------------------------------

def test_map_raw_to_unified():
    raw = SurelyRemoteRawJob(
        job_hash="SR999",
        job_title="Backend Dev",
        company="Acme",
        experience="Mid-Senior level",
        apply_url="https://jobs.surelyremote.com/job/view/SR999",
    )
    unified = _map_raw_to_unified(raw)
    assert unified.source_uid == "SR999"
    assert unified.title == "Backend Dev"
    assert unified.company == "Acme"
    assert unified.seniority == "Mid-Senior level"
    assert unified.source == "surelyremote"
    assert unified.location_raw == "Remote"


# ---------------------------------------------------------------------------
# Dedup tests
# ---------------------------------------------------------------------------

def test_dedup_by_job_id():
    jobs = [
        _make_unified(source_uid="SR1", title="Dev A"),
        _make_unified(source_uid="SR1", title="Dev A"),
        _make_unified(source_uid="SR2", title="Dev B"),
    ]
    result = dedup_jobs(jobs)
    assert len(result) == 2


def test_dedup_by_company_title():
    jobs = [
        _make_unified(source_uid="SR1", title="Dev", company="Acme"),
        _make_unified(source_uid="SR2", title="Dev", company="Acme"),
        _make_unified(source_uid="SR3", title="Manager", company="Acme"),
    ]
    result = dedup_jobs(jobs)
    assert len(result) == 2


def test_dedup_removes_empty_title():
    jobs = [
        _make_unified(title="", company="Acme"),
        _make_unified(title="Valid", company="Acme"),
    ]
    result = dedup_jobs(jobs)
    assert len(result) == 1
    assert result[0].title == "Valid"


def test_dedup_removes_empty_company():
    jobs = [
        _make_unified(title="Dev", company=""),
        _make_unified(title="Dev", company="Acme"),
    ]
    result = dedup_jobs(jobs)
    assert len(result) == 1
    assert result[0].company == "Acme"


def test_dedup_empty_list():
    assert dedup_jobs([]) == []


def test_unified_job_is_frozen():
    job = _make_unified()
    with pytest.raises(AttributeError):
        job.title = "Modified"  # type: ignore[misc]


def test_dedup_preserves_order():
    jobs = [
        _make_unified(source_uid="SR1", title="First"),
        _make_unified(source_uid="SR2", title="Second"),
        _make_unified(source_uid="SR1", title="Duplicate"),
    ]
    result = dedup_jobs(jobs)
    assert len(result) == 2
    assert result[0].title == "First"
    assert result[1].title == "Second"
