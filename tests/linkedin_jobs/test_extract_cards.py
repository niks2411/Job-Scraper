"""Tests for LinkedIn search-result card extraction."""

from platform_analytics.defs.opportunity.linkedin_jobs.utilities import (
    extract_card_company,
    extract_card_date,
    extract_card_location,
    extract_card_title,
    extract_card_url,
)
from platform_analytics.defs.opportunity.linkedin_jobs.raw_assets import (
    _parse_job_cards,
)


# ---------------------------------------------------------------------------
# Sample HTML (synthetic but structurally realistic)
# ---------------------------------------------------------------------------

SAMPLE_CARD_HTML = """
<div class="base-card relative w-full hover:no-underline focus:no-underline
            base-card--link base-search-card base-search-card--link
            job-search-card"
     data-entity-urn="urn:li:jobPosting:12345678">
  <a href="https://www.linkedin.com/jobs/view/software-engineer-at-google-12345678?trk=public"
     class="base-card__full-link" data-tracking-control-name="public_jobs">
  </a>
  <div class="base-search-card__info">
    <h3 class="base-search-card__title">Software Engineer</h3>
    <h4 class="base-search-card__subtitle">
      <a href="https://www.linkedin.com/company/google">Google</a>
    </h4>
    <div class="base-search-card__metadata">
      <span class="job-search-card__location">Bengaluru, Karnataka, India</span>
      <time datetime="2026-06-15">2 days ago</time>
    </div>
  </div>
</div>
</li>
"""

SAMPLE_PAGE_HTML = """
<ul class="jobs-search__results-list">
<div class="base-card base-search-card job-search-card">
  <a href="https://www.linkedin.com/jobs/view/fe-dev-at-meta-11111111?trk=x"
     class="base-card__full-link"></a>
  <div class="base-search-card__info">
    <h3 class="base-search-card__title">Frontend Developer</h3>
    <h4 class="base-search-card__subtitle">Meta</h4>
    <div class="base-search-card__metadata">
      <span class="job-search-card__location">Hyderabad, India</span>
      <time datetime="2026-06-14">3 days ago</time>
    </div>
  </div>
</div>
</li>
<div class="base-card base-search-card job-search-card">
  <a href="https://www.linkedin.com/jobs/view/be-dev-at-amazon-22222222?trk=y"
     class="base-card__full-link"></a>
  <div class="base-search-card__info">
    <h3 class="base-search-card__title">Backend Developer</h3>
    <h4 class="base-search-card__subtitle">Amazon</h4>
    <div class="base-search-card__metadata">
      <span class="job-search-card__location">Mumbai, India</span>
      <time datetime="2026-06-13">4 days ago</time>
    </div>
  </div>
</div>
</li>
</ul>
"""


# ---------------------------------------------------------------------------
# Unit-level tests for individual extraction helpers
# ---------------------------------------------------------------------------

def test_extract_card_title():
    assert extract_card_title(SAMPLE_CARD_HTML) == "Software Engineer"


def test_extract_card_company():
    assert extract_card_company(SAMPLE_CARD_HTML) == "Google"


def test_extract_card_location():
    assert extract_card_location(SAMPLE_CARD_HTML) == "Bengaluru, Karnataka, India"


def test_extract_card_url():
    url = extract_card_url(SAMPLE_CARD_HTML)
    assert url == (
        "https://www.linkedin.com/jobs/view/"
        "software-engineer-at-google-12345678"
    )


def test_extract_card_date():
    assert extract_card_date(SAMPLE_CARD_HTML) == "2 days ago"


# ---------------------------------------------------------------------------
# Edge cases
# ---------------------------------------------------------------------------

def test_extract_card_missing_title():
    html = '<div class="base-card"></div></li>'
    assert extract_card_title(html) == ""


def test_extract_card_missing_url():
    html = (
        '<div class="base-card">'
        '<h3 class="base-search-card__title">Test</h3>'
        "</div></li>"
    )
    assert extract_card_url(html) == ""


# ---------------------------------------------------------------------------
# Integration-level test for _parse_job_cards
# ---------------------------------------------------------------------------

def test_parse_multiple_cards():
    cards = _parse_job_cards(
        SAMPLE_PAGE_HTML,
        search_keyword="Developer",
        search_location="India",
    )
    assert len(cards) == 2
    assert cards[0].title == "Frontend Developer"
    assert cards[0].company == "Meta"
    assert cards[0].search_keyword == "Developer"
    assert cards[1].title == "Backend Developer"
    assert cards[1].company == "Amazon"


def test_parse_empty_html():
    cards = _parse_job_cards("")
    assert cards == []
