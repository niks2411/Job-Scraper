import dagster as dg
from .models import GreenhouseRawJob
from .resources import GreenhouseHttpClient

SLUGS = [
    "gitlab", "canonical", "groww", "druva", "postman", "anthropic", "sourcegraph91", 
    "remote", "netlify", "figma", "asana", "circleci", "automattic"
]

@dg.asset(group_name="greenhouse")
def greenhouse_raw_jobs() -> list[GreenhouseRawJob]:
    client = GreenhouseHttpClient()
    raw_jobs = []
    for slug in SLUGS:
        if slug == "automattic":
            try:
                jobs = client.fetch_automattic_jobs()
                for j in jobs:
                    raw_jobs.append(
                        GreenhouseRawJob(
                            job_id=str(j.get("id", "")),
                            title=j.get("title", ""),
                            company="Automattic",
                            location="Remote",
                            apply_url=j.get("href", "https://automattic.com/work-with-us/"),
                            description=j.get("content", "")
                        )
                    )
            except Exception as e:
                print(f"Failed to fetch Greenhouse for {slug}: {e}")
            continue

        for page in range(1, 5):
            try:
                data = client.fetch_jobs(slug, page)
                jobs = data.get("jobs", [])
                if not jobs:
                    break
                for j in jobs:
                    loc = j.get("location", {})
                    loc_name = loc.get("name", "") if isinstance(loc, dict) else ""
                    raw_jobs.append(
                        GreenhouseRawJob(
                            job_id=str(j.get("id", "")),
                            title=j.get("title", ""),
                            company=j.get("company_name", slug.capitalize()),
                            location=loc_name,
                            apply_url=j.get("absolute_url", ""),
                            description=j.get("content", "")
                        )
                    )
            except Exception as e:
                print(f"Failed to fetch Greenhouse for {slug} page {page}: {e}")
                break
    return raw_jobs

