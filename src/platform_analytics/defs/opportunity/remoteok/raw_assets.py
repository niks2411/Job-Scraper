import dagster as dg
from .models import RemoteokRawJob
from .resources import RemoteokHttpClient

@dg.asset(group_name="remoteok")
def remoteok_raw_jobs() -> list[RemoteokRawJob]:
    client = RemoteokHttpClient()
    jobs_data = client.fetch_jobs()
    raw_jobs = []
    # RemoteOK's first item is a legal statement, skip if no position
    for j in jobs_data:
        if isinstance(j, dict) and "position" in j:
            raw_jobs.append(
                RemoteokRawJob(
                    job_id=str(j.get("id", "")),
                    title=j.get("position", ""),
                    company=j.get("company", ""),
                    location=j.get("location", "Remote"),
                    apply_url=j.get("apply_url", j.get("url", "")),
                    description=j.get("description", "")
                )
            )
    return raw_jobs
