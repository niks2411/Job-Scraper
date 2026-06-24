import os
import time
import dagster as dg
from .models import MicrosoftRawJob
from .resources import MicrosoftHttpClient

# Configurable limits via Environment Variables
MAX_PAGES = int(os.getenv("MICROSOFT_MAX_PAGES", "5"))
PAGE_SIZE = int(os.getenv("MICROSOFT_PAGE_SIZE", "20"))
DELAY_SECONDS = float(os.getenv("MICROSOFT_DELAY_SECONDS", "1.0"))

@dg.asset(group_name="microsoft")
def microsoft_raw_jobs() -> list[MicrosoftRawJob]:
    """Dagster asset to fetch raw job listings and details from Microsoft Careers API."""
    client = MicrosoftHttpClient()
    
    # 1. Fetch all job summaries
    summaries = client.fetch_all_summaries(
        max_pages=MAX_PAGES,
        page_size=PAGE_SIZE,
        delay_seconds=DELAY_SECONDS
    )
    print(f"[microsoft_raw_jobs] Retrieved {len(summaries)} job summaries. Enriching with details...")

    # 2. Iterate and fetch details for each position
    raw_jobs = []
    for i, item in enumerate(summaries):
        pos_id = item.get("id")
        if not pos_id:
            continue

        # Add delay between detail requests to be polite
        if i > 0 and DELAY_SECONDS > 0:
            time.sleep(DELAY_SECONDS)

        # Retrieve job details
        print(f"[microsoft_raw_jobs] Fetching details {i + 1}/{len(summaries)} (ID={pos_id})")
        detail_response = client.fetch_job_details(str(pos_id))
        detail_data = detail_response.get("data", {}) if detail_response else {}

        # Resolve fields
        title = item.get("name") or detail_data.get("name") or ""
        company = "Microsoft"
        
        # Location: join list if locations list is present
        loc_list = item.get("locations") or detail_data.get("locations") or []
        location = ", ".join(loc_list) if loc_list else "Remote"
        
        # Resolve apply URL
        pos_url = item.get("positionUrl") or detail_data.get("positionUrl") or f"/careers/job/{pos_id}"
        apply_url = f"https://careers.microsoft.com{pos_url}"
        
        # Description
        desc = detail_data.get("jobDescription") or ""
        
        # Employment Type (list -> string)
        emp_type_list = detail_data.get("efcustomTextEmploymentType") or []
        employment_type = ", ".join(emp_type_list) if emp_type_list else ""
        
        # Experience
        dept = item.get("department") or detail_data.get("department") or ""
        role_type_list = detail_data.get("efcustomTextRoletype") or []
        role_type = ", ".join(role_type_list) if role_type_list else ""
        experience = f"{dept} - {role_type}" if dept and role_type else (dept or role_type)
        
        # Posted Date timestamp
        posted_at = item.get("postedTs") or detail_data.get("postedTs") or ""

        raw_jobs.append(
            MicrosoftRawJob(
                job_id=str(pos_id),
                title=str(title),
                company=str(company),
                location=str(location),
                apply_url=str(apply_url),
                description=str(desc),
                employment_type=str(employment_type),
                experience=str(experience),
                posted_at=str(posted_at)
            )
        )

    print(f"[microsoft_raw_jobs] Successfully enriched and collected {len(raw_jobs)} raw jobs.")
    return raw_jobs
