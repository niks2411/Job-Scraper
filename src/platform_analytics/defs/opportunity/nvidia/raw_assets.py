import os
import csv
import dagster as dg
from .models import NvidiaRawJob
from .resources import NvidiaWorkdayHttpClient

from .utilities import STATS

from platform_analytics.defs.opportunity.storage.engine import engine
from platform_analytics.defs.opportunity.storage.dto.jobs import job as job_table
from sqlalchemy import select

def get_existing_job_ids() -> set[str]:
    existing = set()
    try:
        with engine.connect() as conn:
            stmt = select(job_table.c.source_uid).where(job_table.c.source == 'nvidia')
            results = conn.execute(stmt).fetchall()
            for r in results:
                existing.add(str(r[0]).strip())
    except Exception as e:
        print(f"[nvidia_raw_jobs] Warning reading existing database jobs: {e}")
    return existing

@dg.asset(group_name="nvidia")
def nvidia_raw_jobs(context: dg.AssetExecutionContext) -> dg.Output[list[NvidiaRawJob]]:
    """Fetch raw NVIDIA job postings, fetching details only for new postings."""
    client = NvidiaWorkdayHttpClient()
    existing_ids = get_existing_job_ids()
    print(f"[nvidia_raw_jobs] Loaded {len(existing_ids)} existing job IDs from master CSV.")

    raw_jobs = []
    seen_ids_this_run = set()
    
    total_fetched = 0
    detailed_calls = 0
    duplicate_count = 0
    
    # Paginate list endpoint (offset 0 to 80, limit 20 per page, up to 100 jobs)
    for offset in range(0, 100, 20):
        print(f"[nvidia_raw_jobs] Fetching list page offset={offset}...")
        data = client.fetch_jobs_list(offset=offset, limit=20)
        postings = data.get("jobPostings", [])
        if not postings:
            print(f"[nvidia_raw_jobs] No postings found at offset {offset}. Stopping list loop.")
            break
            
        total_fetched += len(postings)
        
        for p in postings:
            ext_path = p.get("externalPath")
            if not ext_path:
                continue
                
            # Extract Req ID
            req_id = None
            bullets = p.get("bulletFields", [])
            if bullets and len(bullets) > 0:
                req_id = bullets[0]
            if not req_id:
                req_id = p.get("jobId")
            if not req_id:
                # Fallback: extract from end of externalPath (e.g. _JR2017470)
                parts = ext_path.split("_")
                if len(parts) > 1:
                    req_id = parts[-1]
            if not req_id:
                req_id = ext_path
                
            req_id = str(req_id).strip()
            
            # Check duplication
            if req_id in existing_ids or req_id in seen_ids_this_run:
                duplicate_count += 1
                continue
                
            seen_ids_this_run.add(req_id)
            
            # Fetch details for this new job
            print(f"[nvidia_raw_jobs] Fetching details for {req_id} at {ext_path}...")
            detail_data = client.fetch_job_details(ext_path)
            detailed_calls += 1
            
            info = detail_data.get("jobPostingInfo", {})
            if not info:
                print(f"[nvidia_raw_jobs] Failed to retrieve details for {req_id}. Skipping.")
                continue
                
            # Extract details
            title = info.get("title", p.get("title", ""))
            desc = info.get("jobDescription", "")
            location = info.get("location", p.get("locationsText", "Remote"))
            posted_on = info.get("postedOn", p.get("postedOn", ""))
            time_type = info.get("timeType", "")
            ext_url = info.get("externalUrl", "")
            
            country_desc = ""
            country_obj = info.get("country")
            if isinstance(country_obj, dict):
                country_desc = country_obj.get("descriptor", "")
            elif country_obj:
                country_desc = str(country_obj)
                
            # If external URL is not in info, construct it
            if not ext_url:
                ext_url = f"https://nvidia.wd5.myworkdayjobs.com/NVIDIAExternalCareerSite{ext_path}"
                
            raw_jobs.append(
                NvidiaRawJob(
                    job_id=req_id,
                    title=str(title),
                    description=str(desc),
                    location=str(location),
                    country=str(country_desc),
                    employment_type=str(time_type),
                    apply_url=str(ext_url),
                    posted_on=str(posted_on)
                )
            )

    STATS["jobs_fetched"] = total_fetched
    STATS["jobs_detailed"] = detailed_calls
    STATS["jobs_new"] = len(raw_jobs)
    STATS["jobs_duplicate"] = duplicate_count

    metadata = {
        "jobs_fetched": total_fetched,
        "jobs_detailed": detailed_calls,
        "jobs_new": len(raw_jobs),
        "jobs_duplicate": duplicate_count
    }
    context.add_output_metadata(metadata)
    print(f"[nvidia_raw_jobs] Completed: {metadata}")
    
    return dg.Output(raw_jobs, metadata=metadata)
