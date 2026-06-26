import requests
import time
from bs4 import BeautifulSoup
import json

class MetaHttpClient:
    def __init__(self):
        self.sitemap_url = "https://www.metacareers.com/jobsearch/sitemap.xml"
        self.headers = {
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)"
        }

    def fetch_sitemap_urls(self) -> list[str]:
        """Fetch all active job URLs from the Meta Careers XML sitemap."""
        try:
            print(f"[MetaHttpClient] Fetching sitemap: {self.sitemap_url}")
            resp = requests.get(self.sitemap_url, headers=self.headers, timeout=20)
            resp.raise_for_status()
            
            soup = BeautifulSoup(resp.text, "xml")
            urls = [loc.text.strip() for loc in soup.find_all("loc")]
            
            # Filter to keep only job details links
            job_urls = [u for u in urls if "/profile/job_details/" in u or "/jobs/" in u]
            print(f"[MetaHttpClient] Found {len(job_urls)} job URLs in sitemap.")
            return job_urls
        except Exception as e:
            print(f"[MetaHttpClient] Error fetching sitemap: {e}")
            return []

    def fetch_job_details(self, url: str, retries: int = 3, backoff_factor: float = 2.0) -> dict:
        """Fetch a job details page and parse the JobPosting JSON-LD schema with retries."""
        delay = 2.0
        for attempt in range(retries):
            try:
                resp = requests.get(url, headers=self.headers, timeout=15)
                if resp.status_code == 429:
                    print(f"[MetaHttpClient] 429 Too Many Requests for {url}. Attempt {attempt + 1}/{retries}. Sleeping {delay}s...")
                    time.sleep(delay)
                    delay *= backoff_factor
                    continue
                
                resp.raise_for_status()
                soup = BeautifulSoup(resp.text, "html.parser")
                script = soup.find("script", type="application/ld+json")
                if not script:
                    # Let's check if the page is just a redirect or 404 disguised as 200
                    if "Sorry, something went wrong" in resp.text or "Page Not Found" in resp.text:
                        print(f"[MetaHttpClient] Job page returned error/404 content: {url}")
                        return {}
                    print(f"[MetaHttpClient] No JSON-LD schema found on page: {url}")
                    return {}
                
                try:
                    js_data = json.loads(script.string)
                    if isinstance(js_data, dict) and js_data.get("@type") == "JobPosting":
                        return js_data
                except Exception as parse_err:
                    print(f"[MetaHttpClient] Failed parsing JSON-LD from {url}: {parse_err}")
                
                return {}
            except Exception as e:
                if attempt == retries - 1:
                    print(f"[MetaHttpClient] Failed fetching job details for {url} after {retries} attempts: {e}")
                else:
                    print(f"[MetaHttpClient] Error on attempt {attempt + 1}/{retries} for {url}: {e}. Retrying in {delay}s...")
                    time.sleep(delay)
                    delay *= backoff_factor
        return {}
