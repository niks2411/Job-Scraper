"""Normalisation assets for the LinkedIn jobs pipeline.

Transforms raw HTML into structured data, then deduplicates.
No scraping.  No persistence.
"""

import dagster as dg

from .models import CleanJob, JobDetails
from .utilities import (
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
    now_utc,
)


# ---------------------------------------------------------------------------
# Testable core functions (called by the assets below)
# ---------------------------------------------------------------------------

def _extract_single_detail(
    html: str,
    url: str,
    search_keyword: str = "",
    search_location: str = "",
) -> JobDetails | None:
    """Extract structured fields from one job-detail page.

    Returns ``None`` when neither a title nor a company can be parsed
    (the page is probably unusable).
    """
    title = extract_title(html)
    company = extract_company(html)

    if not title and not company:
        return None

    return JobDetails(
        job_id=make_job_id(url),
        title=title,
        company=company,
        location=extract_location(html),
        url=url,
        description=extract_description(html),
        employment_type=extract_employment_type(html) or None,
        posted_at=extract_posted_date(html) or None,
        applicants=extract_applicants(html) or None,
        salary=extract_salary(html) or None,
        seniority=extract_seniority(html) or None,
        job_function=extract_job_function(html) or None,
        industries=extract_industries(html) or None,
        search_keyword=search_keyword,
        search_location=search_location,
        scraped_at=now_utc(),
    )


def _clean_and_dedup(details: list[JobDetails]) -> list[CleanJob]:
    """Deduplicate by URL / job-ID and remove invalid records.

    Also catches near-duplicates where the same company posts the
    identical job title across multiple locations (e.g. Scoutit spam).
    """
    seen_urls: set[str] = set()
    seen_company_title: set[str] = set()
    clean: list[CleanJob] = []

    for job in details:
        # --- skip invalid records ---
        if not job.title or not job.company:
            continue

        # --- URL / job-ID dedup ---
        url_key = job.url or job.job_id
        if url_key in seen_urls:
            continue

        # --- company + title dedup (catches location-spam) ---
        ct_key = f"{job.company.strip().lower()}|{job.title.strip().lower()}"
        if ct_key in seen_company_title:
            continue

        seen_urls.add(url_key)
        seen_company_title.add(ct_key)
        clean.append(
            CleanJob(
                job_id=job.job_id,
                title=job.title,
                company=job.company,
                location=job.location,
                url=job.url,
                description=job.description,
                employment_type=job.employment_type,
                posted_at=job.posted_at,
                applicants=job.applicants,
                salary=job.salary,
                seniority=job.seniority,
                job_function=job.job_function,
                industries=job.industries,
                search_keyword=job.search_keyword,
                search_location=job.search_location,
                source=job.source,
                scraped_at=job.scraped_at or now_utc(),
            )
        )
    return clean


# ---------------------------------------------------------------------------
# Assets
# ---------------------------------------------------------------------------

@dg.asset(group_name="linkedin_jobs")
def linkedin_job_details(
    linkedin_job_pages: list[dict],
) -> list[JobDetails]:
    """Extract structured job details from raw detail-page HTML.

    Uses the regex-based extraction patterns ported from the n8n
    workflow's *Extract Additional Information* node.
    """
    details: list[JobDetails] = []
    for page in linkedin_job_pages:
        result = _extract_single_detail(
            html=page["html"],
            url=page["url"],
            search_keyword=page.get("search_keyword", ""),
            search_location=page.get("search_location", ""),
        )
        if result is not None:
            details.append(result)
    return details


@dg.asset(group_name="linkedin_jobs")
def linkedin_clean_jobs(
    linkedin_job_details: list[JobDetails],
) -> list[CleanJob]:
    """Deduplicate and validate job details into immutable records.

    Equivalent to the n8n *Tidy up data* node.
    """
    return _clean_and_dedup(linkedin_job_details)
