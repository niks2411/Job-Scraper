"""External service clients for the LinkedIn jobs pipeline.

No parsing logic — only HTTP transport with rate limiting.
"""

import time

import requests


class LinkedInHttpClient:
    """HTTP client for the LinkedIn public (guest) jobs API.

    Wraps ``requests.Session`` with:
    * appropriate browser-like headers
    * configurable inter-request delay to avoid throttling
    """

    SEARCH_URL = (
        "https://www.linkedin.com/jobs-guest/jobs/api/seeMoreJobPostings/search"
    )

    HEADERS = {
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) "
            "Chrome/120.0.0.0 Safari/537.36"
        ),
        "Accept-Language": "en-US,en;q=0.9",
        "Accept": (
            "text/html,application/xhtml+xml,"
            "application/xml;q=0.9,*/*;q=0.8"
        ),
    }

    def __init__(self, delay: float = 1.0):
        self.delay = delay
        self.session = requests.Session()
        self.session.headers.update(self.HEADERS)

    # ----- search results page -------------------------------------------

    def search_jobs(
        self,
        keyword: str,
        location: str,
        start: int = 0,
        count: int = 10,
        experience_level: int = 0,
        job_type: str = "F",
        date_posted: str = "r86400",
    ) -> str:
        """Fetch one page of search results.  Returns raw HTML."""
        params: dict = {
            "keywords": keyword,
            "location": location,
            "start": start,
            "count": count,
        }
        if experience_level:
            params["f_E"] = experience_level
        if job_type:
            params["f_JT"] = job_type
        if date_posted:
            params["f_TPR"] = date_posted

        time.sleep(self.delay)
        resp = self.session.get(self.SEARCH_URL, params=params, timeout=30)
        resp.raise_for_status()
        return resp.text

    # ----- individual job page -------------------------------------------

    def fetch_job_page(self, url: str) -> str:
        """Fetch a single job detail page.  Returns raw HTML."""
        time.sleep(self.delay)
        resp = self.session.get(url, timeout=30)
        resp.raise_for_status()
        return resp.text
