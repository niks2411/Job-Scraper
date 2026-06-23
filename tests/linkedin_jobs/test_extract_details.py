"""Tests for LinkedIn job detail page extraction."""

from platform_analytics.defs.opportunity.linkedin_jobs.utilities import (
    clean_html,
    extract_applicants,
    extract_company,
    extract_description,
    extract_employment_type,
    extract_industries,
    extract_job_function,
    extract_location,
    extract_posted_date,
    extract_salary,
    extract_seniority,
    extract_title,
    make_job_id,
)
from platform_analytics.defs.opportunity.linkedin_jobs.normalize import (
    _extract_single_detail,
)


# ---------------------------------------------------------------------------
# Sample job-detail page (synthetic, structurally realistic)
# ---------------------------------------------------------------------------

SAMPLE_JOB_PAGE = """
<html>
<head>
<title>Software Engineer - Google | LinkedIn</title>
</head>
<body>
<script type="application/ld+json">
{
    "title": "Software Engineer",
    "companyName": "Google",
    "formattedLocation": "Bengaluru, Karnataka, India",
    "description": "We are looking for a Software Engineer to join our team.",
    "employmentType": "FULL_TIME",
    "datePosted": "2026-06-15",
    "industry": "Technology"
}
</script>
<div class="show-more-less-html__markup">
We are looking for a <b>Software Engineer</b> to join our team.
Build scalable distributed systems.
</div>
<span>Entry level</span>
<span>42 applicants</span>
<span>$120,000 - $180,000</span>
<span>Engineering</span>
<span>Information Technology</span>
</body>
</html>
"""

MINIMAL_JOB_PAGE = """
<html><head><title>Data Analyst | LinkedIn</title></head>
<body><h1>Data Analyst</h1></body></html>
"""


# ---------------------------------------------------------------------------
# Individual field extraction
# ---------------------------------------------------------------------------

def test_extract_title():
    assert extract_title(SAMPLE_JOB_PAGE) == "Software Engineer"


def test_extract_company():
    assert extract_company(SAMPLE_JOB_PAGE) == "Google"


def test_extract_location():
    assert extract_location(SAMPLE_JOB_PAGE) == "Bengaluru, Karnataka, India"


def test_extract_description():
    desc = extract_description(SAMPLE_JOB_PAGE)
    assert "Software Engineer" in desc
    assert "scalable distributed" in desc


def test_extract_employment_type():
    assert extract_employment_type(SAMPLE_JOB_PAGE) == "FULL_TIME"


def test_extract_posted_date():
    assert extract_posted_date(SAMPLE_JOB_PAGE) == "2026-06-15"


def test_extract_applicants():
    result = extract_applicants(SAMPLE_JOB_PAGE)
    assert "42" in result


def test_extract_salary():
    result = extract_salary(SAMPLE_JOB_PAGE)
    assert "120,000" in result
    assert "180,000" in result


def test_extract_seniority():
    assert extract_seniority(SAMPLE_JOB_PAGE) == "Entry level"


def test_extract_job_function():
    result = extract_job_function(SAMPLE_JOB_PAGE)
    assert "Engineering" in result
    assert "Information Technology" in result


def test_extract_industries():
    assert extract_industries(SAMPLE_JOB_PAGE) == "Technology"


# ---------------------------------------------------------------------------
# Job ID extraction
# ---------------------------------------------------------------------------

def test_make_job_id_from_url():
    url = "https://www.linkedin.com/jobs/view/software-engineer-at-google-12345678"
    assert make_job_id(url) == "12345678"


def test_make_job_id_with_query_params():
    url = "https://www.linkedin.com/jobs/view/se-at-meta-99887766?trk=public"
    assert make_job_id(url) == "99887766"


def test_make_job_id_fallback():
    url = "https://example.com/no-id-here"
    result = make_job_id(url)
    # Should return a deterministic UUID-5 string, not empty
    assert len(result) > 0
    assert result == make_job_id(url)  # deterministic


# ---------------------------------------------------------------------------
# HTML cleaning
# ---------------------------------------------------------------------------

def test_clean_html_strips_tags():
    assert clean_html("<b>Hello</b> <i>World</i>") == "Hello World"


def test_clean_html_decodes_entities():
    assert clean_html("AT&amp;T Inc.") == "AT&T Inc."
    assert clean_html("&lt;hello&gt;") == ""  # angle brackets look like a tag


def test_clean_html_normalises_whitespace():
    assert clean_html("  lots   of   spaces  ") == "lots of spaces"


def test_clean_html_empty():
    assert clean_html("") == ""


# ---------------------------------------------------------------------------
# Integration: full detail extraction
# ---------------------------------------------------------------------------

def test_extract_single_detail_full_page():
    url = "https://www.linkedin.com/jobs/view/se-at-google-12345678"
    detail = _extract_single_detail(
        SAMPLE_JOB_PAGE, url,
        search_keyword="Software Engineer",
        search_location="India",
    )
    assert detail is not None
    assert detail.job_id == "12345678"
    assert detail.title == "Software Engineer"
    assert detail.company == "Google"
    assert detail.location == "Bengaluru, Karnataka, India"
    assert detail.employment_type == "FULL_TIME"
    assert detail.search_keyword == "Software Engineer"


def test_extract_single_detail_minimal_page():
    url = "https://www.linkedin.com/jobs/view/da-at-acme-55555555"
    detail = _extract_single_detail(MINIMAL_JOB_PAGE, url)
    assert detail is not None
    assert detail.title == "Data Analyst"


def test_extract_single_detail_unusable_page():
    html = "<html><body>Something went wrong</body></html>"
    url = "https://example.com/bad"
    detail = _extract_single_detail(html, url)
    assert detail is None
