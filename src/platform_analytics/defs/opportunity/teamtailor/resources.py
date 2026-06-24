import requests

class TeamtailorHttpClient:
    def __init__(self):
        self.targets = [
            {"company": "Teamtailor", "url": "https://career.teamtailor.com/jobs.rss"},
        ]
        self.headers = {
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
        }

    def fetch_rss_feeds(self) -> list[dict]:
        """Fetches the XML content for all configured Teamtailor targets."""
        feeds = []
        for target in self.targets:
            try:
                resp = requests.get(target["url"], headers=self.headers, timeout=30)
                resp.raise_for_status()
                feeds.append({
                    "company": target["company"],
                    "url": target["url"],
                    "content": resp.content
                })
            except Exception as e:
                print(f"[TeamtailorHttpClient] Failed to fetch {target['company']} feed at {target['url']}: {e}")
        return feeds
