"""External service clients for the SurelyRemote jobs pipeline.

No parsing logic — only HTTP transport with rate limiting.
"""

import json
import os
from pathlib import Path
import time

import requests


class SurelyRemoteHttpClient:
    """HTTP client for the SurelyRemote jobs API.

    Wraps ``requests.Session`` with browser-like headers,
    authenticated cookies, and configurable inter-request delay.
    """

    BASE_URL = "https://jobs.surelyremote.com/api/load-more-jobs/"

    HEADERS = {
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) "
            "Chrome/120.0.0.0 Safari/537.36"
        ),
        "Accept-Language": "en-GB,en-US;q=0.9,en;q=0.8",
        "Accept": (
            "text/html,application/xhtml+xml,"
            "application/xml;q=0.9,*/*;q=0.8"
        ),
    }

    def __init__(self, delay: float = 2.0):
        self.delay = delay
        self.session = requests.Session()
        self.session.headers.update(self.HEADERS)
        self._load_cookies()

    def _load_cookies(self):
        """Load cookies from environment variables or cookies.json files."""
        cookies_dict = {}

        # 1. Try to load from cookies.json in defs/data/surelyremote_jobs/
        paths_to_check = [
            Path(__file__).parent / "cookies.json",
            Path.cwd() / "cookies.json",
            Path.cwd() / "src" / "platform_analytics" / "defs" / "data" / "surelyremote_jobs" / "cookies.json"
        ]
        
        for path in paths_to_check:
            if path.exists():
                try:
                    with open(path, "r", encoding="utf-8") as f:
                        data = json.load(f)
                        # Ensure we don't load the DecryptError placeholders
                        clean_data = {
                            k: v for k, v in data.items() 
                            if isinstance(v, str) and not v.startswith("DecryptError")
                        }
                        if clean_data:
                            cookies_dict.update(clean_data)
                            print(f"[SurelyRemoteHttpClient] Loaded cookies from {path}")
                            break
                except Exception as e:
                    print(f"[SurelyRemoteHttpClient] Warning: failed to read cookies from {path}: {e}")

        # 2. Try to load from environment variable (takes precedence)
        cookies_env = os.getenv("SURELYREMOTE_COOKIES")
        if cookies_env:
            try:
                # Try JSON format
                cookies_dict.update(json.loads(cookies_env))
                print("[SurelyRemoteHttpClient] Loaded cookies from SURELYREMOTE_COOKIES (JSON format)")
            except json.JSONDecodeError:
                # Try Cookie Header format: 'name1=val1; name2=val2'
                env_dict = {}
                for item in cookies_env.split(";"):
                    if "=" in item:
                        k, v = item.split("=", 1)
                        env_dict[k.strip()] = v.strip()
                if env_dict:
                    cookies_dict.update(env_dict)
                    print("[SurelyRemoteHttpClient] Loaded cookies from SURELYREMOTE_COOKIES (header format)")

        if cookies_dict:
            self.session.cookies.update(cookies_dict)
        else:
            print("[SurelyRemoteHttpClient] Warning: No active cookies found. API requests may return 500 errors.")

    def fetch_page(self, page: int, posted_within: str = "day") -> str:
        """Fetch one page of job listings. Returns raw response text."""
        params = {
            "posted_within": posted_within,
            "page": page,
        }
        time.sleep(self.delay)
        resp = self.session.get(self.BASE_URL, params=params, timeout=30)
        resp.raise_for_status()
        return resp.text

    def fetch_detail_page(self, job_hash: str) -> str:
        """Fetch the HTML of a job detail page."""
        url = f"https://jobs.surelyremote.com/job/view/{job_hash}"
        time.sleep(self.delay)
        resp = self.session.get(url, timeout=30)
        resp.raise_for_status()
        return resp.text


