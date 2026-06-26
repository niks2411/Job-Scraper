import requests
import time

class AmazonHttpClient:
    def __init__(self):
        self.url = "https://www.amazon.jobs/en/search.json"
        self.headers = {
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
            "Accept": "application/json"
        }

    def fetch_jobs_page(self, offset: int, limit: int) -> dict:
        """Fetch a single page of job postings from Amazon."""
        params = {
            "offset": offset,
            "result_limit": limit
        }
        try:
            resp = requests.get(self.url, params=params, headers=self.headers, timeout=30)
            resp.raise_for_status()
            return resp.json()
        except Exception as e:
            print(f"[AmazonHttpClient] Error fetching offset {offset} with limit {limit}: {e}")
            return {}

    def fetch_jobs(self, start_offset: int, max_pages: int, page_size: int, delay_seconds: float) -> tuple[list[dict], int]:
        """Fetch multiple pages of jobs starting at start_offset, returning the job list and total hits count."""
        all_jobs = []
        total_hits = 0
        current_offset = start_offset

        for page in range(max_pages):
            if page > 0 and delay_seconds > 0:
                print(f"[AmazonHttpClient] Waiting {delay_seconds}s before next page...")
                time.sleep(delay_seconds)

            print(f"[AmazonHttpClient] Fetching page {page + 1}/{max_pages} (offset={current_offset}, limit={page_size})")
            data = self.fetch_jobs_page(current_offset, page_size)
            if not data:
                print("[AmazonHttpClient] Empty response or error. Stopping.")
                break

            total_hits = data.get("hits", 0)
            jobs = data.get("jobs", [])
            if not jobs:
                print(f"[AmazonHttpClient] No more jobs returned at offset {current_offset}. Stopping.")
                break

            all_jobs.extend(jobs)
            print(f"[AmazonHttpClient] Extracted {len(jobs)} jobs (Total current page run: {len(all_jobs)})")

            if len(all_jobs) >= total_hits:
                print(f"[AmazonHttpClient] Fetched all {total_hits} available jobs. Stopping.")
                break

            current_offset += page_size

        return all_jobs, total_hits
