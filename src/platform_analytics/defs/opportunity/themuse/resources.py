import requests
import time

class ThemuseHttpClient:
    def __init__(self):
        self.headers = {
            "Accept": "application/json",
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"
        }
    def fetch_jobs(self, category: str, page: int) -> dict:
        url = f"https://www.themuse.com/api/public/jobs?page={page}&descending=true&category={category}"
        time.sleep(1)
        resp = requests.get(url, headers=self.headers, timeout=30)
        resp.raise_for_status()
        return resp.json()
