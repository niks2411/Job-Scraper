import dagster as dg
from .models import ArbeitnowRawJob
from .resources import ArbeitnowHttpClient

@dg.asset(group_name="arbeitnow")
def arbeitnow_raw_jobs() -> list[ArbeitnowRawJob]:
    client = ArbeitnowHttpClient()
    jobs_data = client.fetch_jobs()
    raw_jobs = []
    for j in jobs_data.get("data", []):
        job_types = j.get("job_types", [])
        emp_type = job_types[0] if job_types else ""
        raw_jobs.append(
            ArbeitnowRawJob(
                job_id=j.get("slug", ""),
                title=j.get("title", ""),
                company=j.get("company_name", ""),
                location=j.get("location", ""),
                apply_url=j.get("url", ""),
                description=j.get("description", ""),
                employment_type=emp_type
            )
        )
    return raw_jobs
