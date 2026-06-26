import requests

ORACLE_COMPANIES = [
    {
        "company": "JPMorgan",
        "host": "jpmc.fa.oraclecloud.com",
        "site_number": "CX_1001"
    }
]

class OracleHttpClient:
    def __init__(self):
        self.companies = ORACLE_COMPANIES
        self.headers = {
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
            "Accept": "application/json, text/plain, */*"
        }

    def fetch_listings_from_company(self, company: str, host: str, site_number: str) -> list[dict]:
        """Fetch job requisition listings from the ORC Candidate Experience API."""
        all_requisitions = []
        limit = 25
        max_pages = 4

        for page in range(max_pages):
            offset = page * limit
            url = f"https://{host}/hcmRestApi/resources/latest/recruitingCEJobRequisitions"
            
            # Using the comma-separated finder parameter syntax that we verified works!
            params = {
                "onlyData": "true",
                "expand": "requisitionList",
                "finder": f"findReqs;siteNumber={site_number},limit={limit},offset={offset}"
            }
            
            # Ensure Referer is set correctly to bypass potential CSRF/security checks
            headers = self.headers.copy()
            headers["Referer"] = f"https://{host}/hcmUI/CandidateExperience/en/sites/{site_number}/requisitions"

            try:
                print(f"[OracleHttpClient] Fetching {company} listings (Page {page + 1}/{max_pages}, offset={offset})")
                resp = requests.get(url, params=params, headers=headers, timeout=20)
                resp.raise_for_status()
                data = resp.json()
                
                items = data.get("items", [])
                if not items or "requisitionList" not in items[0]:
                    print(f"[OracleHttpClient] No search items/requisitions returned for {company}. Stopping.")
                    break
                
                reqs = items[0]["requisitionList"]
                if not reqs:
                    print(f"[OracleHttpClient] Empty requisitionList on page {page + 1}. Stopping.")
                    break
                
                all_requisitions.extend(reqs)
                
                # Check if we have retrieved all available jobs
                total_jobs = items[0].get("TotalJobsCount", 0)
                if len(all_requisitions) >= total_jobs:
                    print(f"[OracleHttpClient] Retrieved {len(all_requisitions)} out of {total_jobs} total jobs. Stopping.")
                    break
                
                # Stop if we got fewer requisitions than the page limit (reached end of list)
                if len(reqs) < limit:
                    print(f"[OracleHttpClient] Requisitions count ({len(reqs)}) < limit ({limit}). Reached last page. Stopping.")
                    break
            except Exception as e:
                print(f"[OracleHttpClient] Error fetching listings page {page + 1} for {company}: {e}")
                break
                
        return all_requisitions

    def fetch_job_details(self, host: str, site_number: str, job_id: str) -> dict:
        """Fetch full description and details for a specific requisition ID."""
        url = f"https://{host}/hcmRestApi/resources/latest/recruitingCEJobRequisitionDetails/{job_id}"
        params = {
            "onlyData": "true"
        }
        headers = self.headers.copy()
        headers["Referer"] = f"https://{host}/hcmUI/CandidateExperience/en/sites/{site_number}/requisitions/preview/{job_id}"

        try:
            resp = requests.get(url, params=params, headers=headers, timeout=15)
            if resp.status_code == 200:
                return resp.json()
            else:
                print(f"[OracleHttpClient] Non-200 status {resp.status_code} for detail ID {job_id}")
        except Exception as e:
            print(f"[OracleHttpClient] Error fetching details for job ID {job_id}: {e}")
            
        return {}
