import dagster as dg
from .models import WorkdayRawJob
from .resources import WorkdayHttpClient

SLUGS = []  # Empty by default, user can add Workday slugs here

@dg.asset(group_name="workday")
def workday_raw_jobs() -> list[WorkdayRawJob]:
    client = WorkdayHttpClient()
    raw_jobs = []
    for slug in SLUGS:
        try:
            data = client.fetch_jobs(slug)
            for j in data.get("jobPostings", []):
                external_path = j.get("externalPath", "")
                apply_url = f"https://{slug}.wd1.myworkdayjobs.com/en-US/Careers{external_path}"
                raw_jobs.append(
                    WorkdayRawJob(
                        job_id=j.get("bulletinNumber", j.get("jobId", external_path)),
                        title=j.get("title", ""),
                        company=slug.capitalize(),
                        location=j.get("locationsText", "Remote"),
                        apply_url=apply_url,
                        description="",
                        posted_at=j.get("postedOn", "")
                    )
                )
        except Exception as e:
            print(f"Failed to fetch Workday for {slug}: {e}")
    return raw_jobs
