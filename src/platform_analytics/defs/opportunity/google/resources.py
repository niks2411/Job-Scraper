import requests
import os
import time

class GoogleJobsHttpClient:
    def __init__(self):
        self.api_key = os.getenv("SERPAPI_API_KEY", "")
        self.headers = {
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"
        }
    def fetch_jobs(self, query: str) -> dict:
        if not self.api_key:
            return {}
        url = f"https://serpapi.com/search.json?engine=google_jobs&q={query}&api_key={self.api_key}"
        time.sleep(1)
        resp = requests.get(url, headers=self.headers, timeout=30)
        resp.raise_for_status()
        return resp.json()
