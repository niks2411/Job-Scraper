"""Raw collection assets for the SurelyRemote jobs pipeline.

These assets fetch and extract raw data.
No cleaning.  No database.  No normalisation.

Uses a stateful page cursor (state.json) to scrape ONE page per run,
cycling through pages 1→TOTAL_PAGES, then looping back to page 1.
Same pattern as the LinkedIn pipeline's role rotation.
"""

import json
import os

import dagster as dg

from .models import SurelyRemoteRawJob
from .resources import SurelyRemoteHttpClient
from .utilities import (
    extract_html_from_response,
    parse_job_cards,
    extract_description,
    extract_summary_field,
    extract_salary,
    extract_location,
)

# ---------------------------------------------------------------------------
# Module-level defaults (overridable via env vars)
# ---------------------------------------------------------------------------

TOTAL_PAGES = int(os.getenv("SURELYREMOTE_TOTAL_PAGES", "6"))


# ---------------------------------------------------------------------------
# Assets
# ---------------------------------------------------------------------------

@dg.asset(group_name="surelyremote_jobs")
def surelyremote_pages() -> list[dict]:
    """Pick the NEXT single page to scrape using a stateful cursor.

    Reads ``state.json`` to find which page was scraped last, advances to
    the next page (wrapping around after TOTAL_PAGES), writes the new
    state, and returns a single-element list ``[{"page": N}]``.

    If ``SURELYREMOTE_PAGE`` env var is set, it overrides the cursor and
    scrapes that specific page without updating state.
    """
    page_override = os.getenv("SURELYREMOTE_PAGE")
    if page_override:
        page_num = int(page_override)
        print(f"[surelyremote_pages] Override: scraping page {page_num}")
        return [{"page": page_num}]

    # --- Stateful cursor (same pattern as LinkedIn's role rotation) ---
    state_file = os.path.join(os.path.dirname(__file__), "state.json")
    last_page = 0

    if os.path.exists(state_file):
        try:
            with open(state_file, "r") as f:
                last_page = json.load(f).get("last_page", 0)
        except Exception:
            pass

    # Advance: 0→1, 1→2, ..., TOTAL_PAGES→1 (wrap around)
    next_page = (last_page % TOTAL_PAGES) + 1

    # Save new state
    try:
        with open(state_file, "w") as f:
            json.dump({"last_page": next_page}, f, indent=2)
    except Exception as exc:
        print(f"[surelyremote_pages] Warning: Failed to write state: {exc}")

    print(
        f"[surelyremote_pages] Stateful cursor: last_page={last_page} → "
        f"scraping page {next_page}/{TOTAL_PAGES}"
    )
    return [{"page": next_page}]


@dg.asset(group_name="surelyremote_jobs")
def surelyremote_raw_jobs(
    surelyremote_pages: list[dict],
) -> list[SurelyRemoteRawJob]:
    """Fetch each page from SurelyRemote, fetch details for each card, and extract raw job data."""
    client = SurelyRemoteHttpClient()
    all_jobs: list[SurelyRemoteRawJob] = []

    for page_info in surelyremote_pages:
        page_num = page_info["page"]
        try:
            raw_text = client.fetch_page(page_num)
            html = extract_html_from_response(raw_text)
            cards = parse_job_cards(html)
            for card in cards:
                job_hash = card["job_hash"]
                try:
                    detail_html = client.fetch_detail_page(job_hash)
                    description = extract_description(detail_html)
                    employment_type = extract_summary_field(detail_html, "Employment")
                    experience = extract_summary_field(detail_html, "Experience")
                    posted_at = extract_summary_field(detail_html, "Posted")
                    salary = extract_salary(detail_html)
                    location = extract_location(detail_html) or "Remote"
                except Exception as detail_exc:
                    print(
                        f"[surelyremote_raw_jobs] Warning: Failed to fetch details for {job_hash}: {detail_exc}"
                    )
                    description = ""
                    employment_type = ""
                    experience = ""
                    posted_at = ""
                    salary = ""
                    location = "Remote"

                all_jobs.append(
                    SurelyRemoteRawJob(
                        job_hash=job_hash,
                        job_title=card["job_title"],
                        company=card["company"],
                        location=location,
                        employment_type=employment_type,
                        experience=experience,
                        apply_url=f"https://jobs.surelyremote.com/job/view/{job_hash}",
                        description=description,
                        salary=salary,
                        posted_at=posted_at,
                    )
                )
            print(
                f"[surelyremote_raw_jobs] Page {page_num}: "
                f"extracted {len(cards)} cards with full details"
            )
        except Exception as exc:
            print(
                f"[surelyremote_raw_jobs] Failed page {page_num}: {exc}"
            )
    return all_jobs


