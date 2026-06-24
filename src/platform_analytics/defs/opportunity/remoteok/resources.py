import requests
import time

class RemoteokHttpClient:
    def __init__(self):
        self.url = "https://remoteok.com/api"
        self.headers = {
            "Accept": "application/json",
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
            "Cache-Control": "no-cache"
        }
    def fetch_jobs(self) -> list:
        resp = requests.get(self.url, headers=self.headers, timeout=30)
        resp.raise_for_status()
        return resp.json()
