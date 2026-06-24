import dagster as dg
from .models import AshbyRawJob
from .resources import AshbyHttpClient

SLUGS = [
    "vercel", "supabase", "raycast", "posthog", "cursor", "perplexity", 
    "resend", "clerk", "zapier", "buffer", "airbyte", "clickup", "docker"
]

@dg.asset(group_name="ashby")
def ashby_raw_jobs() -> list[AshbyRawJob]:
    client = AshbyHttpClient()
    raw_jobs = []
    for slug in SLUGS:
        for page in range(1, 6):
            try:
                data = client.fetch_jobs(slug, page)
                jobs = data.get("jobs", [])
                if not jobs:
                    break
                for j in jobs:
                    desc = j.get("descriptionHtml", j.get("descriptionPlain", ""))
                    raw_jobs.append(
                        AshbyRawJob(
                            job_id=str(j.get("id", "")),
                            title=j.get("title", ""),
                            company=slug.capitalize(),
                            location=j.get("location", ""),
                            apply_url=j.get("jobUrl", j.get("applyUrl", "")),
                            description=desc,
                            employment_type=j.get("employmentType", "")
                        )
                    )
            except Exception as e:
                print(f"Failed to fetch Ashby for {slug} page {page}: {e}")
                break
    return raw_jobs
