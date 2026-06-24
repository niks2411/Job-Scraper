import requests
import time

class AshbyHttpClient:
    def __init__(self):
        self.headers = {
            "Accept": "application/json",
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"
        }
    def fetch_jobs(self, slug: str, page: int) -> dict:
        url = f"https://api.ashbyhq.com/posting-api/job-board/{slug}?page={page}"
        time.sleep(1)
        resp = requests.get(url, headers=self.headers, timeout=30)
        resp.raise_for_status()
        return resp.json()
