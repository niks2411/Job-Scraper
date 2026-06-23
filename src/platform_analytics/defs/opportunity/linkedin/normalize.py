"""Normalisation assets for the LinkedIn jobs pipeline.

Transforms raw HTML into structured data, then deduplicates into UnifiedJob.
No scraping.  No persistence.
"""

import dagster as dg

from ..models import UnifiedJob
from ..normalize import dedup_jobs
from .models import JobDetails
from .utilities import (
    extract_applicants,
    extract_company,
    extract_description,
    extract_description_html,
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


def _extract_single_detail(
    html: str,
    url: str,
    search_keyword: str = "",
    search_location: str = "",
) -> JobDetails | None:
    """Extract structured fields from one job-detail page.

    Returns ``None`` when neither a title nor a company can be parsed.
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
        description_html=extract_description_html(html) or None,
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


def _to_unified(detail: JobDetails) -> UnifiedJob:
    return UnifiedJob(
        source_uid=detail.job_id,
        title=detail.title,
        company=detail.company,
        location_raw=detail.location,
        url=detail.url,
        source=detail.source,
        scraped_at=detail.scraped_at or now_utc(),
        description_html=detail.description_html or None,
        description_text=detail.description or None,
        employment_type=detail.employment_type,
        seniority=detail.seniority,
        salary=detail.salary,
        job_function=detail.job_function,
        industries=detail.industries,
        posted_at=detail.posted_at,
    )


@dg.asset(group_name="linkedin")
def linkedin_job_details(
    linkedin_job_pages: list[dict],
) -> list[JobDetails]:
    """Extract structured job details from raw detail-page HTML."""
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


@dg.asset(group_name="linkedin")
def linkedin_clean_jobs(
    linkedin_job_details: list[JobDetails],
) -> list[UnifiedJob]:
    """Convert detail records to UnifiedJob and deduplicate."""
    unified = [_to_unified(d) for d in linkedin_job_details if d.title and d.company]
    return dedup_jobs(unified)
