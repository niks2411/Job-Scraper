import requests
import time

class NvidiaWorkdayHttpClient:
    def __init__(self):
        self.headers = {
            "Accept": "application/json",
            "Content-Type": "application/json",
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
        }
        self.list_url = "https://nvidia.wd5.myworkdayjobs.com/wday/cxs/nvidia/NVIDIAExternalCareerSite/jobs"
        self.detail_base_url = "https://nvidia.wd5.myworkdayjobs.com/wday/cxs/nvidia/NVIDIAExternalCareerSite"

    def fetch_jobs_list(self, offset: int = 0, limit: int = 20) -> dict:
        """Fetch list of jobs from the Workday POST endpoint."""
        payload = {"limit": limit, "offset": offset, "searchText": ""}
        try:
            resp = requests.post(self.list_url, json=payload, headers=self.headers, timeout=25)
            resp.raise_for_status()
            return resp.json()
        except Exception as e:
            print(f"[NvidiaWorkdayHttpClient] Error fetching jobs list at offset {offset}: {e}")
            return {}

    def fetch_job_details(self, external_path: str) -> dict:
        """Fetch job details. Tries GET first, falls back to POST with empty body."""
        url = f"{self.detail_base_url}{external_path}"
        
        # 1. Try GET
        try:
            time.sleep(0.5)  # Politeness delay
            resp = requests.get(url, headers=self.headers, timeout=25)
            if resp.status_code == 200:
                return resp.json()
        except Exception as e:
            print(f"[NvidiaWorkdayHttpClient] GET failed for details at {external_path}: {e}")

        # 2. Try POST fallback
        try:
            resp = requests.post(url, json={}, headers=self.headers, timeout=25)
            if resp.status_code == 200:
                return resp.json()
            resp.raise_for_status()
        except Exception as e:
            print(f"[NvidiaWorkdayHttpClient] POST fallback failed for details at {external_path}: {e}")
            
        return {}
