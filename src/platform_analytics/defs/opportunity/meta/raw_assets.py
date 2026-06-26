import os
import time
import re
import dagster as dg
from .models import MetaRawJob
from .resources import MetaHttpClient

# Configurable limits via Environment Variables
MAX_JOBS = int(os.getenv("META_MAX_JOBS", "50"))
DELAY_SECONDS = float(os.getenv("META_DELAY_SECONDS", "1.5"))

@dg.asset(group_name="meta")
def meta_raw_jobs() -> list[MetaRawJob]:
    """Dagster asset to fetch Meta Careers jobs via sitemap and JSON-LD details."""
    client = MetaHttpClient()
    
    # 1. Fetch job URLs from sitemap
    urls = client.fetch_sitemap_urls()
    print(f"[meta_raw_jobs] Retrieved {len(urls)} job detail URLs from sitemap.")
    
    if not urls:
        print("[meta_raw_jobs] No job URLs found. Skipping.")
        return []
        
    # Limit the number of jobs fetched to avoid excessive requests
    urls_to_fetch = urls[:MAX_JOBS]
    print(f"[meta_raw_jobs] Fetching details for first {len(urls_to_fetch)} jobs (Limit: {MAX_JOBS}).")
    
    raw_jobs = []
    for idx, url in enumerate(urls_to_fetch):
        if idx > 0 and DELAY_SECONDS > 0:
            time.sleep(DELAY_SECONDS)
            
        # Extract job_id from URL
        match = re.search(r"/(?:job_details|jobs)/(\d+)", url)
        if not match:
            print(f"[meta_raw_jobs] Skipping URL (could not extract job_id): {url}")
            continue
            
        job_id = match.group(1)
        print(f"[meta_raw_jobs] Fetching job {idx + 1}/{len(urls_to_fetch)} (ID={job_id})")
        
        js_data = client.fetch_job_details(url)
        if not js_data:
            print(f"[meta_raw_jobs] No valid job details returned for ID={job_id}")
            continue
            
        # Extract location
        locations_list = []
        job_loc = js_data.get("jobLocation", [])
        if isinstance(job_loc, list):
            for loc in job_loc:
                if isinstance(loc, dict):
                    name = loc.get("name")
                    if name:
                        locations_list.append(name)
                    else:
                        addr = loc.get("address", {})
                        if isinstance(addr, dict):
                            city = addr.get("addressLocality")
                            region = addr.get("addressRegion")
                            if city and region:
                                locations_list.append(f"{city}, {region}")
                            elif city:
                                locations_list.append(city)
        elif isinstance(job_loc, dict):
            name = job_loc.get("name")
            if name:
                locations_list.append(name)
                
        location_str = ", ".join(locations_list) if locations_list else "Remote"
        
        raw_jobs.append(
            MetaRawJob(
                job_id=job_id,
                title=js_data.get("title", ""),
                company="Meta",
                location=location_str,
                apply_url=url,
                description=js_data.get("description", ""),
                responsibilities=js_data.get("responsibilities", ""),
                qualifications=js_data.get("qualifications", ""),
                employment_type=str(js_data.get("employmentType", "Full-time")),
                date_posted=js_data.get("datePosted", ""),
                valid_through=js_data.get("validThrough", "")
            )
        )
        
    print(f"[meta_raw_jobs] Successfully fetched and parsed {len(raw_jobs)} raw jobs.")
    return raw_jobs
