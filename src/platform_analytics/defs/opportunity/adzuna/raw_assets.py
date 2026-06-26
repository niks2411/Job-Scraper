import dagster as dg
from .models import AdzunaRawJob
from .resources import AdzunaHttpClient

QUERIES = [
    "software engineer", "frontend developer", "backend developer", "full stack developer", 
    "react developer", "nodejs developer", "python developer", "data analyst", "business analyst", 
    "product manager", "customer support remote", "digital marketing", "graphic designer remote",
    "software engineer india", "frontend developer india", "backend developer india", 
    "full stack developer india", "react developer remote india", "nodejs developer india", 
    "python developer india", "java developer india", "golang developer india", "devops engineer india", 
    "data analyst india", "data scientist india", "business analyst india", "ui ux designer india", 
    "graphic designer india", "product manager india", "project manager india", 
    "customer support remote india", "technical support india", "hr recruiter india", 
    "talent acquisition india", "digital marketing india", "seo specialist india", 
    "sales executive india", "business development executive india", "fresher jobs india", 
    "graduate trainee india", "entry level software engineer india", "software engineer internship india", 
    "frontend internship india", "data analyst internship india", "software engineer bangalore", 
    "software engineer hyderabad", "software engineer pune", "software engineer noida", 
    "software engineer gurgaon", "software engineer chennai", "remote jobs india", 
    "work from home jobs india", "hybrid jobs india"
]

@dg.asset(group_name="adzuna")
def adzuna_raw_jobs() -> list[AdzunaRawJob]:
    client = AdzunaHttpClient()
    raw_jobs = []
    # To prevent rate-limiting and long runs, limit to first 10 queries during local runs unless specified
    limit_queries = QUERIES[:10]
    for q in limit_queries:
        for page in range(1, 3):  # scrape 2 pages to be fast and avoid limits
            try:
                data = client.fetch_jobs(q, page)
                results = data.get("results", [])
                if not results:
                    break
                for j in results:
                    comp = j.get("company", {})
                    comp_name = comp.get("display_name", "Adzuna") if isinstance(comp, dict) else "Adzuna"
                    loc = j.get("location", {})
                    loc_name = loc.get("display_name", "") if isinstance(loc, dict) else ""
                    salary_min = j.get("salary_min")
                    salary_max = j.get("salary_max")
                    sal = f"{salary_min} - {salary_max}" if salary_min and salary_max else ""
                    raw_jobs.append(
                        AdzunaRawJob(
                            job_id=str(j.get("id", "")),
                            title=j.get("title", ""),
                            company=comp_name,
                            location=loc_name,
                            apply_url=j.get("redirect_url", ""),
                            description=j.get("description", ""),
                            employment_type=j.get("contract_type", ""),
                            salary=sal,
                            posted_at=j.get("created", "")
                        )
                    )
            except Exception as e:
                print(f"Failed to fetch Adzuna for {q} page {page}: {e}")
                break
    return raw_jobs
