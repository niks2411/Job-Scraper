"""Tests for SurelyRemote job card extraction."""

from platform_analytics.defs.opportunity.surelyremote_jobs.utilities import (
    clean_html_text,
    extract_html_from_response,
    parse_job_cards,
)


# ---------------------------------------------------------------------------
# Sample HTML (synthetic but structurally realistic)
# ---------------------------------------------------------------------------

SAMPLE_HTML = """
<div class="job-card">
  <a href="/job/view/SR12345" class="job-link">
    <p class="company-name">Acme Corp</p>
    <h3 class="job-title">Senior Python Developer</h3>
  </a>
</div>
<div class="job-card">
  <a href="/job/view/SR67890" class="job-link">
    <p class="company-name">TechStart <span>Inc</span></p>
    <h3 class="job-title">Full Stack Engineer</h3>
  </a>
</div>
"""

SAMPLE_JSON_RESPONSE = '{"html": "<a href=\\"/job/view/SR11111\\"><p>TestCo</p><h3>Data Analyst</h3></a>"}'


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------

def test_parse_job_cards_extracts_multiple():
    cards = parse_job_cards(SAMPLE_HTML)
    assert len(cards) == 2
    assert cards[0]["job_hash"] == "SR12345"
    assert cards[0]["job_title"] == "Senior Python Developer"
    assert cards[0]["company"] == "Acme Corp"
    assert cards[1]["job_hash"] == "SR67890"
    assert cards[1]["job_title"] == "Full Stack Engineer"
    assert cards[1]["company"] == "TechStart Inc"


def test_parse_job_cards_empty_html():
    cards = parse_job_cards("")
    assert cards == []


def test_parse_job_cards_no_matches():
    cards = parse_job_cards("<div>No jobs here</div>")
    assert cards == []


def test_clean_html_text_strips_tags():
    assert clean_html_text("<b>Hello</b> <i>World</i>") == "Hello World"


def test_clean_html_text_normalises_whitespace():
    assert clean_html_text("  lots   of   spaces  ") == "lots of spaces"


def test_clean_html_text_empty():
    assert clean_html_text("") == ""


def test_extract_html_from_json_response():
    html = extract_html_from_response('{"html": "<div>test</div>"}')
    assert html == "<div>test</div>"


def test_extract_html_from_invalid_json():
    html = extract_html_from_response("not json at all")
    assert html == "not json at all"


def test_extract_html_from_empty_json():
    html = extract_html_from_response('{"other": "field"}')
    assert html == ""
