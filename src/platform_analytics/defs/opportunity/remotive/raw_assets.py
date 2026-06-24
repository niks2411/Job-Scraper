import dagster as dg
from .models import RemotiveRawJob
from .resources import RemotiveHttpClient

@dg.asset(group_name="remotive")
def remotive_raw_jobs() -> list[RemotiveRawJob]:
    client = RemotiveHttpClient()
    jobs_data = client.fetch_jobs()
    raw_jobs = []
    for j in jobs_data.get("jobs", []):
        raw_jobs.append(
            RemotiveRawJob(
                job_id=str(j.get("id", "")),
                title=j.get("title", ""),
                company=j.get("company_name", ""),
                location=j.get("candidate_required_location", "Remote"),
                apply_url=j.get("url", ""),
                description=j.get("description", ""),
                employment_type=j.get("job_type", "")
            )
        )
    return raw_jobs
