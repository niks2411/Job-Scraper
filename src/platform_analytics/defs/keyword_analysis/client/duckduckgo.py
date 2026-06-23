import requests


DUCKDUCKGO_API = "https://api.duckduckgo.com/"


def fetch_search_engine_page_results(keyword: str) -> (list[dict], bool):
    params = {
        "q": keyword,
        "format": "json",
        "no_redirect": 1,
        "no_html": 1,
        "skip_disambig": 1,
    }

    headers = {
        "User-Agent": "SerpSignalBot/1.0 (+https://meracareer.io)"
    }

    resp = requests.get(DUCKDUCKGO_API, params=params, headers=headers, timeout=10)
    resp.raise_for_status()
    response = resp.json()
    top_urls = extract_top_urls(response)
    return top_urls, bool(response.get("AbstractText"))


def extract_top_urls(ddg_json: dict, limit: int = 5) -> list[dict]:
    results = []

    for item in ddg_json.get("Results", []):
        if "FirstURL" in item:
            results.append({
                "position": len(results) + 1,
                "url": item["FirstURL"],
                "title": item.get("Text"),
            })
        if len(results) >= limit:
            return results

    for topic in ddg_json.get("RelatedTopics", []):
        if isinstance(topic, dict) and "FirstURL" in topic:
            results.append({
                "position": len(results) + 1,
                "url": topic["FirstURL"],
                "title": topic.get("Text"),
            })
        elif isinstance(topic, dict) and "Topics" in topic:
            for sub in topic["Topics"]:
                if "FirstURL" in sub:
                    results.append({
                        "position": len(results) + 1,
                        "url": sub["FirstURL"],
                        "title": sub.get("Text"),
                    })
                if len(results) >= limit:
                    return results

    return results

