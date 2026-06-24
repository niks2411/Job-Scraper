import json
import os
import dagster as dg
from .models import AmazonRawJob
from .resources import AmazonHttpClient

# Configurable limits via Environment Variables
MAX_PAGES = int(os.getenv("AMAZON_MAX_PAGES", "1"))
PAGE_SIZE = int(os.getenv("AMAZON_PAGE_SIZE", "100"))
DELAY_SECONDS = float(os.getenv("AMAZON_DELAY_SECONDS", "1.0"))

@dg.asset(group_name="amazon")
def amazon_raw_jobs() -> list[AmazonRawJob]:
    """Dagster asset to fetch raw job listings from Amazon Jobs API using a stateful offset cursor."""
    client = AmazonHttpClient()
    
    # 1. Determine starting offset via cursor or override
    override_offset = os.getenv("AMAZON_OFFSET")
    state_file = os.path.join(os.path.dirname(__file__), "state.json")
    last_offset = 0

    if override_offset is not None:
        start_offset = int(override_offset)
        print(f"[amazon_raw_jobs] Env override: starting at offset {start_offset}")
    else:
        if os.path.exists(state_file):
            try:
                with open(state_file, "r") as f:
                    last_offset = json.load(f).get("last_offset", 0)
            except Exception as e:
                print(f"[amazon_raw_jobs] Warning: Failed to read state.json: {e}")
        start_offset = last_offset
        print(f"[amazon_raw_jobs] Stateful cursor: starting at offset {start_offset}")

    # 2. Fetch jobs from the client
    jobs_data, total_hits = client.fetch_jobs(
        start_offset=start_offset,
        max_pages=MAX_PAGES,
        page_size=PAGE_SIZE,
        delay_seconds=DELAY_SECONDS
    )
    print(f"[amazon_raw_jobs] Fetched {len(jobs_data)} raw jobs (Total available hits: {total_hits})")

    # 3. Update stateful cursor
    if override_offset is None:
        next_offset = start_offset + (MAX_PAGES * PAGE_SIZE)
        # Wrap around if next_offset exceeds total hits or reaches Amazon's offset limit (typically 10,000)
        if next_offset >= total_hits or next_offset >= 10000:
            print(f"[amazon_raw_jobs] Next offset {next_offset} exceeds limit. Wrapping back to 0.")
            next_offset = 0
            
        try:
            with open(state_file, "w") as f:
                json.dump({"last_offset": next_offset}, f, indent=2)
            print(f"[amazon_raw_jobs] Updated state.json: next_offset={next_offset}")
        except Exception as e:
            print(f"[amazon_raw_jobs] Warning: Failed to write state.json: {e}")

    # 4. Map API response to Raw Job models
    raw_jobs = []
    for j in jobs_data:
        job_id = j.get("id_icims") or j.get("id") or ""
        if not job_id:
            continue

        title = j.get("title") or ""
        company = j.get("company_name") or "Amazon"
        location = j.get("normalized_location") or j.get("location") or "Remote"
        
        # Resolve apply URL: prefer url_next_step, fallback to constructing it from job_path
        apply_url = j.get("url_next_step") or ""
        if not apply_url and j.get("job_path"):
            apply_url = f"https://www.amazon.jobs{j['job_path']}"

        # Combine description and qualifications
        desc = j.get("description") or ""
        bq = j.get("basic_qualifications") or ""
        pq = j.get("preferred_qualifications") or ""
        full_desc = desc
        if bq:
            full_desc += f"\n\nBasic Qualifications:\n{bq}"
        if pq:
            full_desc += f"\n\nPreferred Qualifications:\n{pq}"

        employment_type = j.get("job_schedule_type") or ""
        experience = j.get("job_category") or ""
        posted_at = j.get("posted_date") or ""

        raw_jobs.append(
            AmazonRawJob(
                job_id=str(job_id),
                title=str(title),
                company=str(company),
                location=str(location),
                apply_url=str(apply_url),
                description=str(full_desc),
                employment_type=str(employment_type),
                experience=str(experience),
                posted_at=str(posted_at)
            )
        )

    return raw_jobs
