import dagster as dg
from bs4 import BeautifulSoup
from .models import TeamtailorRawJob
from .resources import TeamtailorHttpClient

@dg.asset(group_name="teamtailor")
def teamtailor_raw_jobs() -> list[TeamtailorRawJob]:
    client = TeamtailorHttpClient()
    feeds = client.fetch_rss_feeds()
    raw_jobs = []

    for feed in feeds:
        company_name = feed["company"]
        soup = BeautifulSoup(feed["content"], "xml")
        items = soup.find_all("item")

        for item in items:
            title = item.find("title").text if item.find("title") else ""
            link = item.find("link").text if item.find("link") else ""
            description = item.find("description").text if item.find("description") else ""
            guid = item.find("guid").text if item.find("guid") else link
            pub_date = item.find("pubDate").text if item.find("pubDate") else ""
            
            # Remote status from feed
            remote_status = item.find("remoteStatus").text if item.find("remoteStatus") else ""

            # Extract location(s)
            locations_list = []
            locs = item.find("locations")
            if locs:
                for loc in locs.find_all("location"):
                    city = loc.find("city").text if loc.find("city") else ""
                    country = loc.find("country").text if loc.find("country") else ""
                    loc_parts = [p for p in [city, country] if p]
                    if loc_parts:
                        locations_list.append(", ".join(loc_parts))
            
            location_str = "; ".join(locations_list) if locations_list else "Remote"
            
            # Combine remote status if it is explicit
            if remote_status and remote_status.lower() == "remote" and "remote" not in location_str.lower():
                location_str = f"Remote ({location_str})"

            raw_jobs.append(
                TeamtailorRawJob(
                    job_id=guid,
                    title=title,
                    company=company_name,
                    location=location_str,
                    apply_url=link,
                    description=description,
                    employment_type=remote_status,
                    posted_at=pub_date
                )
            )

    return raw_jobs
