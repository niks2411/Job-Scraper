import requests
import time

class HtmlJsonLdHttpClient:
    def __init__(self):
        self.headers = {
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
            "Accept": "text/html"
        }
    def fetch_html(self, url: str) -> str:
        time.sleep(1)
        resp = requests.get(url, headers=self.headers, timeout=30)
        resp.raise_for_status()
        return resp.text
