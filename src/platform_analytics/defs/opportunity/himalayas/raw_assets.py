import dagster as dg
from .models import HimalayasRawJob
from .resources import HimalayasHttpClient

@dg.asset(group_name="himalayas")
def himalayas_raw_jobs() -> list[HimalayasRawJob]:
    client = HimalayasHttpClient()
    raw_jobs = []
    for page in range(1, 6):
        try:
            data = client.fetch_page(page)
            for j in data.get("jobs", []):
                company_info = j.get("company", {})
                company_name = company_info.get("name", "Himalayas") if isinstance(company_info, dict) else "Himalayas"
                raw_jobs.append(
                    HimalayasRawJob(
                        job_id=str(j.get("id", "")),
                        title=j.get("title", ""),
                        company=company_name,
                        location=j.get("location", "Remote"),
                        apply_url=j.get("application_link", j.get("link", "")),
                        description=j.get("description", ""),
                        employment_type=j.get("employment_type", ""),
                        posted_at=str(j.get("pub_date", ""))
                    )
                )
        except Exception as e:
            print(f"Failed to fetch Himalayas page {page}: {e}")
    return raw_jobs
