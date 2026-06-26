import requests
import time

class SmartrecruitersHttpClient:
    def __init__(self):
        self.headers = {
            "Accept": "application/json",
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"
        }
    def fetch_postings(self, slug: str, offset: int) -> dict:
        url = f"https://api.smartrecruiters.com/v1/companies/{slug}/postings?status=PUBLIC&limit=100&offset={offset}"
        time.sleep(1)
        resp = requests.get(url, headers=self.headers, timeout=30)
        resp.raise_for_status()
        return resp.json()
