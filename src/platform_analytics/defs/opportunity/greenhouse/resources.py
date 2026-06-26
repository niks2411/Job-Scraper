import requests
import time
from bs4 import BeautifulSoup
import json
import re

class GreenhouseHttpClient:
    def __init__(self):
        self.headers = {
            "Accept": "application/json",
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
        }
    def fetch_jobs(self, slug: str, page: int) -> dict:
        url = f"https://boards-api.greenhouse.io/v1/boards/{slug}/jobs?content=true&page={page}"
        time.sleep(1)
        resp = requests.get(url, headers=self.headers, timeout=30)
        resp.raise_for_status()
        return resp.json()

    def fetch_automattic_jobs(self) -> list:
        url = "https://automattic.com/jobs/"
        time.sleep(1)
        resp = requests.get(url, headers=self.headers, timeout=30)
        resp.raise_for_status()
        soup = BeautifulSoup(resp.text, 'html.parser')
        for script in soup.find_all("script"):
            if script.string and "ghJobsData" in script.string:
                match = re.search(r"ghJobsData\s*=\s*(\[.*?\])\s*(?:;|\n|$)", script.string, re.DOTALL)
                if match:
                    return json.loads(match.group(1))
        return []

