import requests

class RemotiveHttpClient:
    def __init__(self):
        self.url = "https://remotive.com/api/remote-jobs?limit=500"
        self.headers = {
            "Accept": "application/json",
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"
        }
    def fetch_jobs(self) -> dict:
        resp = requests.get(self.url, headers=self.headers, timeout=30)
        resp.raise_for_status()
        return resp.json()
