import dagster as dg
from bs4 import BeautifulSoup
import json
from .models import HtmlJsonLdRawJob
from .resources import HtmlJsonLdHttpClient

URLS = [
    {"company": "Turing", "url": "https://www.turing.com/jobs"},
    {"company": "Toptal", "url": "https://www.toptal.com/careers"},
    {"company": "Canonical", "url": "https://canonical.com/careers/all"},
]

@dg.asset(group_name="html_json_ld")
def html_json_ld_raw_jobs() -> list[HtmlJsonLdRawJob]:
    client = HtmlJsonLdHttpClient()
    raw_jobs = []
    for item in URLS:
        company = item["company"]
        url = item["url"]
        try:
            html = client.fetch_html(url)
            soup = BeautifulSoup(html, "html.parser")
            scripts = soup.find_all("script", type="application/ld+json")
            found = False
            for s in scripts:
                try:
                    data = json.loads(s.string)
                    # Check if it's list or single
                    items = data if isinstance(data, list) else [data]
                    for it in items:
                        if isinstance(it, dict) and it.get("@type") == "JobPosting":
                            found = True
                            org = it.get("hiringOrganization", {})
                            org_name = org.get("name", company) if isinstance(org, dict) else company
                            loc = it.get("jobLocation", {})
                            loc_str = "Remote"
                            if isinstance(loc, dict):
                                addr = loc.get("address", {})
                                if isinstance(addr, dict):
                                    loc_str = addr.get("addressLocality", "Remote")
                            
                            raw_jobs.append(
                                HtmlJsonLdRawJob(
                                    job_id=it.get("identifier", {}).get("value", it.get("url", "")) if isinstance(it.get("identifier"), dict) else it.get("url", ""),
                                    title=it.get("title", ""),
                                    company=org_name,
                                    location=loc_str,
                                    apply_url=it.get("url", url),
                                    description=it.get("description", ""),
                                    employment_type=str(it.get("employmentType", ""))
                                )
                            )
                except Exception:
                    continue
            
            # Simple fallback parser if no JSON-LD found (e.g. scrape a few text cards)
            if not found:
                print(f"No JSON-LD JobPosting found for {company} at {url} -- running card fallback")
                # Canonical lists jobs in list-item classes
                for section in soup.find_all(["section", "div", "li"]):
                    # simple heuristic for job title link
                    a = section.find("a", href=True)
                    if a and ("careers" in a["href"] or "jobs" in a["href"] or "careers/" in a["href"]):
                        title_text = a.get_text(strip=True)
                        if title_text and len(title_text) < 100:
                            raw_jobs.append(
                                HtmlJsonLdRawJob(
                                    job_id=a["href"],
                                    title=title_text,
                                    company=company,
                                    location="Remote",
                                    apply_url=a["href"] if a["href"].startswith("http") else f"https://{company.lower()}.com" + a["href"],
                                    description=""
                                )
                            )
        except Exception as e:
            print(f"Failed to fetch html_json_ld for {company}: {e}")
    return raw_jobs
