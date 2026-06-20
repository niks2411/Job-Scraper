"""Raw collection assets for the LinkedIn jobs pipeline.

These assets scrape and extract raw data.
No cleaning.  No database.  No normalisation.
"""

import json
import os
import re

import dagster as dg

from .models import JobCard, JobSearchConfig
from .resources import LinkedInHttpClient
from .utilities import (
    extract_card_company,
    extract_card_date,
    extract_card_location,
    extract_card_title,
    extract_card_url,
)

# ---------------------------------------------------------------------------
# Module-level defaults (overridable via env vars)
# ---------------------------------------------------------------------------

SEARCH_ROLES = [
    # Tech
    "Software Engineer",
    "Frontend Developer",
    "Backend Developer",
    "Full Stack Developer",
    "Data Engineer",
    "Data Scientist",
    "DevOps Engineer",
    "QA Engineer",
    # Product & Design
    "Product Manager",
    "Product Designer",
    "UI/UX Designer",
    # Sales & Success
    "Sales Manager",
    "Business Development Representative",
    "Account Executive",
    "Customer Success Manager",
    # HR & Operations
    "Operations Manager",
    "Human Resources Manager",
    "Talent Acquisition Specialist",
    "Project Manager",
    "Business Analyst",
    # Marketing
    "Marketing Manager",
    "Digital Marketing Specialist",
    "Content Writer",
    # Finance
    "Financial Analyst",
    "Accountant",
]


SEARCH_LOCATION = "India"


# ---------------------------------------------------------------------------
# Testable core functions (called by the assets below)
# ---------------------------------------------------------------------------

def _parse_job_cards(
    page_html: str,
    search_keyword: str = "",
    search_location: str = "",
) -> list[JobCard]:
    """Parse job cards from a single search-results HTML page."""
    cards: list[JobCard] = []
    card_blocks = re.findall(r'<div class="base-card[\s\S]*?</li>', page_html)
    for block in card_blocks:
        url = extract_card_url(block)
        if not url:
            continue
        cards.append(
            JobCard(
                title=extract_card_title(block),
                company=extract_card_company(block),
                location=extract_card_location(block),
                url=url,
                posted_date=extract_card_date(block),
                search_keyword=search_keyword,
                search_location=search_location,
            )
        )
    return cards


# ---------------------------------------------------------------------------
# Assets
# ---------------------------------------------------------------------------

@dg.asset(group_name="linkedin_jobs")
def linkedin_search_config() -> list[JobSearchConfig]:
    """Produce one ``JobSearchConfig`` per target role.

    If the ``LINKEDIN_ROLES`` env var is set, we run those explicit roles.
    Otherwise, we run a stateful cursor: we read the last-run role from
    ``state.json``, cycle to the next role in ``SEARCH_ROLES``, and update the state.
    """
    roles_env = os.getenv("LINKEDIN_ROLES")
    if roles_env:
        roles = [r.strip() for r in roles_env.split(",") if r.strip()]
    else:
        # Stateful cursor
        state_file = os.path.join(os.path.dirname(__file__), "state.json")
        last_role = None
        if os.path.exists(state_file):
            try:
                with open(state_file, "r") as f:
                    last_role = json.load(f).get("last_role")
            except Exception:
                pass

        if last_role in SEARCH_ROLES:
            current_index = (SEARCH_ROLES.index(last_role) + 1) % len(SEARCH_ROLES)
        else:
            current_index = 0
        selected_role = SEARCH_ROLES[current_index]

        # Save new state
        try:
            with open(state_file, "w") as f:
                json.dump({"last_role": selected_role}, f, indent=2)
        except Exception as exc:
            print(f"[linkedin_search_config] Warning: Failed to write state: {exc}")

        roles = [selected_role]

    location = os.getenv("LINKEDIN_LOCATION", SEARCH_LOCATION)

    return [
        JobSearchConfig(
            keyword=role.strip(),
            location=location,
            experience_level=int(os.getenv("LINKEDIN_EXP_LEVEL", "0")),
            job_type=os.getenv("LINKEDIN_JOB_TYPE", "F"),
            date_posted=os.getenv("LINKEDIN_DATE_POSTED", "r86400"),
            max_jobs=int(os.getenv("LINKEDIN_MAX_JOBS", "10")),
            chunk_size=int(os.getenv("LINKEDIN_CHUNK_SIZE", "25")),
        )
        for role in roles
        if role.strip()
    ]


@dg.asset(group_name="linkedin_jobs")
def linkedin_search_batches(
    linkedin_search_config: list[JobSearchConfig],
) -> list[dict]:
    """Generate pagination batches for every search configuration.

    Each batch is a dict ready to be passed to
    ``LinkedInHttpClient.search_jobs``.
    """
    batches: list[dict] = []
    for cfg in linkedin_search_config:
        for start in range(0, cfg.max_jobs, 10):
            batches.append(
                {
                    "keyword": cfg.keyword,
                    "location": cfg.location,
                    "start": start,
                    "count": 10,
                    "experience_level": cfg.experience_level,
                    "job_type": cfg.job_type,
                    "date_posted": cfg.date_posted,
                }
            )
    return batches


@dg.asset(group_name="linkedin_jobs")
def linkedin_search_pages(
    linkedin_search_batches: list[dict],
) -> list[dict]:
    """Fetch LinkedIn search-result pages for every batch.

    Returns a list of dicts, each containing the raw HTML together with
    the keyword / location context that produced it.
    """
    client = LinkedInHttpClient()
    pages: list[dict] = []
    for batch in linkedin_search_batches:
        try:
            html = client.search_jobs(
                keyword=batch["keyword"],
                location=batch["location"],
                start=batch["start"],
                count=batch["count"],
                experience_level=batch["experience_level"],
                job_type=batch["job_type"],
                date_posted=batch["date_posted"],
            )
            if html and html.strip():
                pages.append(
                    {
                        "html": html,
                        "keyword": batch["keyword"],
                        "location": batch["location"],
                    }
                )
        except Exception as exc:
            # Log but continue — don't fail the whole pipeline for one page
            print(
                f"[linkedin_search_pages] Failed batch "
                f"start={batch['start']} keyword={batch['keyword']}: {exc}"
            )
    return pages


@dg.asset(group_name="linkedin_jobs")
def linkedin_job_cards(
    linkedin_search_pages: list[dict],
) -> list[JobCard]:
    """Extract job-card data from every search-result HTML page."""
    all_cards: list[JobCard] = []
    for page in linkedin_search_pages:
        cards = _parse_job_cards(
            page["html"],
            search_keyword=page.get("keyword", ""),
            search_location=page.get("location", ""),
        )
        all_cards.extend(cards)
    return all_cards


@dg.asset(group_name="linkedin_jobs")
def linkedin_job_pages(
    linkedin_job_cards: list[JobCard],
) -> list[dict]:
    """Fetch the detail-page HTML for each job card.

    Returns a list of dicts containing the URL, raw HTML, and search
    context — all plain strings for clean serialisation.
    """
    client = LinkedInHttpClient()
    results: list[dict] = []
    for card in linkedin_job_cards:
        try:
            html = client.fetch_job_page(card.url)
            results.append(
                {
                    "url": card.url,
                    "html": html,
                    "search_keyword": card.search_keyword,
                    "search_location": card.search_location,
                }
            )
        except Exception as exc:
            print(
                f"[linkedin_job_pages] Failed to fetch {card.url}: {exc}"
            )
    return results
