import dagster as dg
from .models import LeverRawJob
from .resources import LeverHttpClient

SLUGS = [
    "atlassian", "gohighlevel", "meesho"
]

@dg.asset(group_name="lever")
def lever_raw_jobs() -> list[LeverRawJob]:
    client = LeverHttpClient()
    raw_jobs = []
    for slug in SLUGS:
        for offset in [0, 100, 200, 300]:
            try:
                data = client.fetch_postings(slug, offset)
                if not data:
                    break
                for j in data:
                    cats = j.get("categories", {})
                    loc = cats.get("location", "") if isinstance(cats, dict) else ""
                    commit = cats.get("commitment", "") if isinstance(cats, dict) else ""
                    raw_jobs.append(
                        LeverRawJob(
                            job_id=str(j.get("id", "")),
                            title=j.get("text", ""),
                            company=slug.capitalize(),
                            location=loc,
                            apply_url=j.get("hostedUrl", ""),
                            description=j.get("descriptionPlain", ""),
                            employment_type=commit
                        )
                    )
            except Exception as e:
                print(f"Failed to fetch Lever for {slug} offset {offset}: {e}")
                break
    return raw_jobs
