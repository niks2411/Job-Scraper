import dagster as dg
from .models import GoogleJobsRawJob
from .resources import GoogleJobsHttpClient

QUERIES = [
    "wellfound software engineer remote india", "wellfound frontend developer remote india",
    "wellfound backend developer remote india", "wellfound full stack developer remote india",
    "startup jobs remote india software engineer", "startup react developer remote india"
]

@dg.asset(group_name="google")
def google_jobs_raw_jobs() -> list[GoogleJobsRawJob]:
    client = GoogleJobsHttpClient()
    raw_jobs = []
    # Scrape only a few queries to avoid rate limits
    for q in QUERIES[:3]:
        try:
            data = client.fetch_jobs(q)
            results = data.get("jobs_results", [])
            for j in results:
                extensions = j.get("detected_extensions", {})
                posted = extensions.get("posted_at", "") if isinstance(extensions, dict) else ""
                emp = extensions.get("schedule_type", "") if isinstance(extensions, dict) else ""
                raw_jobs.append(
                    GoogleJobsRawJob(
                        job_id=j.get("job_id", j.get("source_link", "")),
                        title=j.get("title", ""),
                        company=j.get("company_name", "Google Jobs"),
                        location=j.get("location", "Remote"),
                        apply_url=j.get("source_link", j.get("share_link", "")),
                        description=j.get("description", ""),
                        posted_at=posted,
                        employment_type=emp
                    )
                )
        except Exception as e:
            print(f"Failed to fetch Google Jobs query {q}: {e}")
    return raw_jobs
