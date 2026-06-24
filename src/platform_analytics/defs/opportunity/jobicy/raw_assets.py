import dagster as dg
from .models import JobicyRawJob
from .resources import JobicyHttpClient

@dg.asset(group_name="jobicy")
def jobicy_raw_jobs() -> list[JobicyRawJob]:
    client = JobicyHttpClient()
    raw_jobs = []
    for geo in ["apac", "usa"]:
        try:
            data = client.fetch_jobs_for_geo(geo)
            for j in data.get("jobs", []):
                raw_jobs.append(
                    JobicyRawJob(
                        job_id=str(j.get("id", "")),
                        title=j.get("jobTitle", ""),
                        company=j.get("companyName", ""),
                        location=j.get("jobLocation", ""),
                        apply_url=j.get("url", ""),
                        description=j.get("jobDescription", ""),
                        employment_type=j.get("jobType", ""),
                        posted_at=j.get("pubDate", "")
                    )
                )
        except Exception as e:
            print(f"Failed to fetch Jobicy geo {geo}: {e}")
    return raw_jobs
