import dagster as dg
from .models import SmartrecruitersRawJob
from .resources import SmartrecruitersHttpClient

SLUGS = ["PhonePe", "Freshworks", "Meesho"]

@dg.asset(group_name="smartrecruiters")
def smartrecruiters_raw_jobs() -> list[SmartrecruitersRawJob]:
    client = SmartrecruitersHttpClient()
    raw_jobs = []
    for slug in SLUGS:
        for offset in [0, 100, 200, 300, 400]:
            try:
                data = client.fetch_postings(slug, offset)
                content = data.get("content", [])
                if not content:
                    break
                for j in content:
                    job_id = j.get("id", "")
                    loc = j.get("location", {})
                    loc_city = loc.get("city", "Remote") if isinstance(loc, dict) else "Remote"
                    apply_url = f"https://jobs.smartrecruiters.com/{slug}/{job_id}"
                    raw_jobs.append(
                        SmartrecruitersRawJob(
                            job_id=str(job_id),
                            title=j.get("name", ""),
                            company=slug.capitalize(),
                            location=loc_city,
                            apply_url=apply_url,
                            description=""
                        )
                    )
            except Exception as e:
                print(f"Failed to fetch SmartRecruiters for {slug} offset {offset}: {e}")
                break
    return raw_jobs
