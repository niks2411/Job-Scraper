import requests

class IcimsHttpClient:
    def __init__(self):
        self.targets = [
            {"company": "iCIMS", "domain": "customer0.jibeapply.com"},
            {"company": "FedEx", "domain": "fedex.jibeapply.com"},
        ]
        self.headers = {
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
            "Accept": "application/json"
        }

    def fetch_jobs_from_client(self, company: str, domain: str) -> list[dict]:
        """Fetch jobs from a specific Jibe client domain, paginating up to 3 pages."""
        all_jobs = []
        limit = 25
        max_pages = 3

        for page in range(1, max_pages + 1):
            url = f"https://{domain}/api/jobs"
            params = {
                "limit": limit,
                "page": page,
                "sortBy": "relevance",
                "descending": "false",
                "internal": "false"
            }
            try:
                print(f"[IcimsHttpClient] Fetching {company} jobs (Page {page}/{max_pages}) from {url}")
                resp = requests.get(url, params=params, headers=self.headers, timeout=30)
                resp.raise_for_status()
                data = resp.json()
                
                jobs = data.get("jobs", [])
                if not jobs:
                    print(f"[IcimsHttpClient] No more jobs returned for {company} on page {page}. Stopping.")
                    break
                
                all_jobs.extend(jobs)
                
                # Check if totalCount is reached
                total_count = data.get("totalCount", 0)
                if len(all_jobs) >= total_count:
                    print(f"[IcimsHttpClient] Reached total count of {total_count} jobs for {company}. Stopping.")
                    break
            except Exception as e:
                print(f"[IcimsHttpClient] Error fetching page {page} for {company}: {e}")
                break
                
        return all_jobs
