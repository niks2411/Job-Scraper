import dagster as dg
from .models import OracleRawJob
from .resources import OracleHttpClient

@dg.asset(group_name="oracle")
def oracle_raw_jobs() -> list[OracleRawJob]:
    """Dagster asset to fetch raw listings and descriptions from Oracle Recruiting Cloud."""
    client = OracleHttpClient()
    raw_jobs = []

    for target in client.companies:
        company_name = target["company"]
        host = target["host"]
        site_number = target["site_number"]

        # 1. Fetch job requisition listings
        listings = client.fetch_listings_from_company(company_name, host, site_number)
        print(f"[oracle_raw_jobs] Found {len(listings)} listings for {company_name}")

        for item in listings:
            job_id = item.get("Id")
            if not job_id:
                continue

            title = item.get("Title") or ""
            posted_date = item.get("PostedDate") or ""
            location = item.get("PrimaryLocation") or "Remote"
            job_family = item.get("JobFamily") or ""

            # Construct default preview URL
            apply_url = f"https://{host}/hcmUI/CandidateExperience/en/sites/{site_number}/requisitions/preview/{job_id}"

            # 2. Fetch full details for description
            detail_data = client.fetch_job_details(host, site_number, job_id)

            # Get description from details or fallback to short description from listing
            desc = detail_data.get("ExternalDescriptionStr") or detail_data.get("Description") or item.get("ShortDescriptionStr") or ""
            
            # Optionally enrich description with qualifications and responsibilities if present in details
            qualifications = detail_data.get("ExternalQualificationsStr") or detail_data.get("InternalQualificationsStr")
            responsibilities = detail_data.get("ExternalResponsibilitiesStr") or detail_data.get("InternalResponsibilitiesStr")
            
            if qualifications:
                desc += f"\n\nQualifications:\n{qualifications}"
            if responsibilities:
                desc += f"\n\nResponsibilities:\n{responsibilities}"

            employment_type = detail_data.get("JobSchedule") or detail_data.get("WorkerType") or ""
            experience = detail_data.get("StudyLevel") or ""

            raw_jobs.append(
                OracleRawJob(
                    job_id=str(job_id),
                    title=str(title),
                    company=str(company_name),
                    location=str(location),
                    apply_url=str(apply_url),
                    description=str(desc),
                    employment_type=str(employment_type),
                    experience=str(experience),
                    posted_at=str(posted_date)
                )
            )

    return raw_jobs
