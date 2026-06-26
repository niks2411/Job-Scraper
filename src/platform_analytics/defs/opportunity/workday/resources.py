import requests
import time

class WorkdayHttpClient:
    def __init__(self):
        self.headers = {
            "Accept": "application/json, text/plain, */*",
            "Content-Type": "application/json",
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"
        }
    def fetch_jobs(self, slug: str, offset: int = 0) -> dict:
        url = f"https://{slug}.wd1.myworkdayjobs.com/wday/cxs/{slug}/Careers/jobs"
        payload = {"limit": 20, "offset": offset, "searchText": ""}
        time.sleep(1)
        resp = requests.post(url, json=payload, headers=self.headers, timeout=30)
        resp.raise_for_status()
        return resp.json()
