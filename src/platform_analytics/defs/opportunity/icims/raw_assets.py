import dagster as dg
from .models import IcimsRawJob
from .resources import IcimsHttpClient

@dg.asset(group_name="icims")
def icims_raw_jobs() -> list[IcimsRawJob]:
    client = IcimsHttpClient()
    raw_jobs = []

    for target in client.targets:
        company_name = target["company"]
        domain = target["domain"]
        jobs_data = client.fetch_jobs_from_client(company_name, domain)

        for j in jobs_data:
            jdata = j.get("data", {})
            req_id = jdata.get("req_id") or jdata.get("slug") or j.get("id", "")
            title = jdata.get("title", "")
            
            # Resolve company name with target fallback
            company = jdata.get("hiring_organization") or company_name
            
            # Resolve location
            location = jdata.get("full_location") or jdata.get("short_location") or "Remote"
            
            apply_url = jdata.get("apply_url") or ""
            description = jdata.get("description") or ""
            employment_type = jdata.get("employment_type") or ""
            posted_date = jdata.get("posted_date") or ""

            raw_jobs.append(
                IcimsRawJob(
                    job_id=str(req_id),
                    title=str(title),
                    company=str(company),
                    location=str(location),
                    apply_url=str(apply_url),
                    description=str(description),
                    employment_type=str(employment_type),
                    posted_at=str(posted_date)
                )
            )

    return raw_jobs
