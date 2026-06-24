import requests
import time

class LeverHttpClient:
    def __init__(self):
        self.headers = {
            "Accept": "application/json",
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"
        }
    def fetch_postings(self, slug: str, offset: int) -> list:
        url = f"https://api.lever.co/v0/postings/{slug}?mode=json&limit=100&offset={offset}"
        time.sleep(1)
        resp = requests.get(url, headers=self.headers, timeout=30)
        resp.raise_for_status()
        return resp.json()
