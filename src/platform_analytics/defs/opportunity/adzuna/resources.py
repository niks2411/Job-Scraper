import requests
import time
import os

class AdzunaHttpClient:
    def __init__(self):
        self.app_id = os.getenv("ADZUNA_APP_ID", "0de215df")
        self.app_key = os.getenv("ADZUNA_APP_KEY", "1cc2bd1764ea7f6952f8d4c45e4cb0ea")
        self.headers = {
            "Accept": "application/json",
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"
        }
    def fetch_jobs(self, what: str, page: int) -> dict:
        url = f"https://api.adzuna.com/v1/api/jobs/in/search/{page}?app_id={self.app_id}&app_key={self.app_key}&results_per_page=50&what={what}"
        time.sleep(0.5)
        resp = requests.get(url, headers=self.headers, timeout=30)
        resp.raise_for_status()
        return resp.json()
