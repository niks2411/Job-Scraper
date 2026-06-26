import dagster as dg
from .models import ThemuseRawJob
from .resources import ThemuseHttpClient

CATEGORIES = [
    "software engineer", "frontend developer", "backend developer", "data analyst",
    "product manager", "customer support", "digital marketing", "hr recruiter", "content writer"
]

@dg.asset(group_name="themuse")
def themuse_raw_jobs() -> list[ThemuseRawJob]:
    client = ThemuseHttpClient()
    raw_jobs = []
    for cat in CATEGORIES:
        for page in range(1, 4):
            try:
                data = client.fetch_jobs(cat, page)
                results = data.get("results", [])
                if not results:
                    break
                for j in results:
                    locs = j.get("locations", [])
                    loc_str = ", ".join([l.get("name", "") for l in locs if isinstance(l, dict)]) if isinstance(locs, list) else "Remote"
                    comp = j.get("company", {})
                    comp_name = comp.get("name", "TheMuse") if isinstance(comp, dict) else "TheMuse"
                    refs = j.get("refs", {})
                    apply_url = refs.get("landing_page", "") if isinstance(refs, dict) else ""
                    levels = j.get("levels", [])
                    level_str = ", ".join([lv.get("name", "") for lv in levels if isinstance(lv, dict)]) if isinstance(levels, list) else ""
                    raw_jobs.append(
                        ThemuseRawJob(
                            job_id=str(j.get("id", "")),
                            title=j.get("name", ""),
                            company=comp_name,
                            location=loc_str,
                            apply_url=apply_url,
                            description=j.get("contents", ""),
                            employment_type=level_str
                        )
                    )
            except Exception as e:
                print(f"Failed to fetch TheMuse for {cat} page {page}: {e}")
                break
    return raw_jobs
