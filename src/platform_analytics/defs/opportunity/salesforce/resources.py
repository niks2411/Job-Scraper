import requests

class SalesforceHttpClient:
    def __init__(self):
        self.url = "https://a.sfdcstatic.com/digital/xsf/careers/prod/jobs_1.json"
        self.headers = {
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)"
        }

    def fetch_jobs(self) -> dict:
        """Fetch all Salesforce jobs from the static JSON endpoint."""
        try:
            resp = requests.get(self.url, headers=self.headers, timeout=25)
            resp.raise_for_status()
            return resp.json()
        except Exception as e:
            print(f"[SalesforceHttpClient] Error fetching jobs: {e}")
            return {}
