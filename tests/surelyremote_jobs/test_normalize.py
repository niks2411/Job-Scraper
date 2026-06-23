"""Tests for SurelyRemote job normalisation and deduplication."""

import pytest
from datetime import datetime, timezone

from platform_analytics.defs.opportunity.surelyremote_jobs.models import (
    SurelyRemoteCleanJob,
    SurelyRemoteRawJob,
)
from platform_analytics.defs.opportunity.surelyremote_jobs.normalize import (
    _dedup_jobs,
    _map_raw_to_clean,
)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _make_clean(**overrides) -> SurelyRemoteCleanJob:
    defaults = {
        "job_id": "SR100",
        "title": "Python Developer",
        "company": "TestCo",
        "location": "Remote",
        "employment_type": None,
        "experience": None,
        "salary": None,
        "description": None,
        "apply_url": "https://jobs.surelyremote.com/job/view/SR100",
        "source": "surelyremote",
        "posted_at": None,
        "scraped_at": datetime(2026, 6, 18, tzinfo=timezone.utc),
    }
    defaults.update(overrides)
    return SurelyRemoteCleanJob(**defaults)


# ---------------------------------------------------------------------------
# Mapping tests
# ---------------------------------------------------------------------------

def test_map_raw_to_clean():
    raw = SurelyRemoteRawJob(
        job_hash="SR999",
        job_title="Backend Dev",
        company="Acme",
        experience="Mid-Senior level",
        apply_url="https://jobs.surelyremote.com/job/view/SR999",
    )
    clean = _map_raw_to_clean(raw)
    assert clean.job_id == "SR999"
    assert clean.title == "Backend Dev"
    assert clean.company == "Acme"
    assert clean.experience == "Mid-Senior level"
    assert clean.source == "surelyremote"
    assert clean.location == "Remote"


# ---------------------------------------------------------------------------
# Dedup tests
# ---------------------------------------------------------------------------

def test_dedup_by_job_id():
    jobs = [
        _make_clean(job_id="SR1", title="Dev A"),
        _make_clean(job_id="SR1", title="Dev A"),
        _make_clean(job_id="SR2", title="Dev B"),
    ]
    result = _dedup_jobs(jobs)
    assert len(result) == 2


def test_dedup_by_company_title():
    jobs = [
        _make_clean(job_id="SR1", title="Dev", company="Acme"),
        _make_clean(job_id="SR2", title="Dev", company="Acme"),
        _make_clean(job_id="SR3", title="Manager", company="Acme"),
    ]
    result = _dedup_jobs(jobs)
    assert len(result) == 2


def test_dedup_removes_empty_title():
    jobs = [
        _make_clean(title="", company="Acme"),
        _make_clean(title="Valid", company="Acme"),
    ]
    result = _dedup_jobs(jobs)
    assert len(result) == 1
    assert result[0].title == "Valid"


def test_dedup_removes_empty_company():
    jobs = [
        _make_clean(title="Dev", company=""),
        _make_clean(title="Dev", company="Acme"),
    ]
    result = _dedup_jobs(jobs)
    assert len(result) == 1
    assert result[0].company == "Acme"


def test_dedup_empty_list():
    assert _dedup_jobs([]) == []


def test_clean_job_is_frozen():
    job = _make_clean()
    with pytest.raises(AttributeError):
        job.title = "Modified"


def test_dedup_preserves_order():
    jobs = [
        _make_clean(job_id="SR1", title="First"),
        _make_clean(job_id="SR2", title="Second"),
        _make_clean(job_id="SR1", title="Duplicate"),
    ]
    result = _dedup_jobs(jobs)
    assert len(result) == 2
    assert result[0].title == "First"
    assert result[1].title == "Second"
