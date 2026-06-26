import requests
import time

class MicrosoftHttpClient:
    def __init__(self):
        self.search_url = "https://apply.careers.microsoft.com/api/pcsx/search"
        self.detail_url = "https://apply.careers.microsoft.com/api/pcsx/position_details"
        self.headers = {
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
            "Accept": "application/json"
        }

    def fetch_search_page(self, start: int, limit: int) -> dict:
        """Fetch a single page of job summaries from Microsoft."""
        params = {
            "domain": "microsoft.com",
            "query": "",
            "location": "",
            "start": start,
            "sort_by": "timestamp"
        }
        try:
            resp = requests.get(self.search_url, params=params, headers=self.headers, timeout=25)
            resp.raise_for_status()
            return resp.json()
        except Exception as e:
            print(f"[MicrosoftHttpClient] Error fetching search page at start {start}: {e}")
            return {}

    def fetch_job_details(self, position_id: str, retries: int = 3, backoff_factor: float = 2.0) -> dict:
        """Fetch full job details for a specific position ID with retry backoff."""
        params = {
            "position_id": position_id,
            "domain": "microsoft.com"
        }
        delay = 2.0
        for attempt in range(retries):
            try:
                resp = requests.get(self.detail_url, params=params, headers=self.headers, timeout=15)
                if resp.status_code == 429:
                    print(f"[MicrosoftHttpClient] 429 Too Many Requests for position_id {position_id}. Attempt {attempt + 1}/{retries}. Sleeping {delay}s...")
                    time.sleep(delay)
                    delay *= backoff_factor
                    continue
                resp.raise_for_status()
                return resp.json()
            except Exception as e:
                if attempt == retries - 1:
                    print(f"[MicrosoftHttpClient] Failed fetching position details for {position_id} after {retries} attempts: {e}")
                else:
                    print(f"[MicrosoftHttpClient] Error on attempt {attempt + 1}/{retries} for {position_id}: {e}. Retrying in {delay}s...")
                    time.sleep(delay)
                    delay *= backoff_factor
        return {}

    def fetch_all_summaries(self, max_pages: int, page_size: int, delay_seconds: float) -> list[dict]:
        """Fetch multiple pages of job summaries, paginating via start parameter."""
        all_positions = []
        start = 0

        for page in range(max_pages):
            if page > 0 and delay_seconds > 0:
                time.sleep(delay_seconds)

            print(f"[MicrosoftHttpClient] Fetching search page {page + 1}/{max_pages} (start={start}, size={page_size})")
            data = self.fetch_search_page(start, page_size)
            if not data:
                break

            positions = data.get("data", {}).get("positions", [])
            if not positions:
                print(f"[MicrosoftHttpClient] No more positions returned at start {start}. Stopping.")
                break

            all_positions.extend(positions)
            print(f"[MicrosoftHttpClient] Extracted {len(positions)} job summaries (Total: {len(all_positions)})")

            if len(positions) < page_size:
                print(f"[MicrosoftHttpClient] Returned positions ({len(positions)}) < page_size ({page_size}). Reached end.")
                break

            start += page_size

        return all_positions
