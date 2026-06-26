import dagster as dg
from .models import WorkableRawJob
from .resources import WorkableHttpClient

SLUGS = ["zepto", "cred", "shiprocket", "hackerrank", "browserstack"]

@dg.asset(group_name="workable")
def workable_raw_jobs() -> list[WorkableRawJob]:
    client = WorkableHttpClient()
    raw_jobs = []
    for slug in SLUGS:
        try:
            data = client.fetch_jobs(slug)
            for j in data.get("results", []):
                loc = j.get("location", {})
                loc_city = loc.get("city", "") if isinstance(loc, dict) else ""
                raw_jobs.append(
                    WorkableRawJob(
                        job_id=str(j.get("id", "")),
                        title=j.get("title", ""),
                        company=slug.capitalize(),
                        location=loc_city,
                        apply_url=j.get("url", ""),
                        description=j.get("description", ""),
                        employment_type=j.get("type", "")
                    )
                )
        except Exception as e:
            print(f"Failed to fetch Workable for {slug}: {e}")
    return raw_jobs
