from dagster import asset
from datetime import datetime, timezone
from platform_analytics.defs.keyword_analysis.models import SerpSignal, KeywordRecord
from platform_analytics.defs.keyword_analysis.utilities import canonicalize


DUCKDUCKGO_API = "https://api.duckduckgo.com/"

@asset(deps=["normalized_keywords"])
def serp_signals(normalized_keywords: list[KeywordRecord]) -> list[SerpSignal]:
    """
    Fetch SERP intelligence for normalized keywords.
    Uses free scraping / headless / mock implementation.
    """

    results: list[SerpSignal] = []

    for kw in normalized_keywords[:10]:  # limit for cost & dev
        keyword = kw.keyword
        canonical = canonicalize(keyword)

        # 🔹 PLACEHOLDER (replace with Playwright / Serp scraping)
        serp_data = {
            "top_urls": [
                {
                    "position": 1,
                    "url": "https://competitor.com/resume-format",
                    "title": "Best Resume Format 2025"
                }
            ],
            "paa_questions": [
                "What is the best resume format?",
                "How do I write a resume in 2025?"
            ],
            "has_featured_snippet": True,
        }

        results.append(
            SerpSignal(
                keyword=keyword,
                canonical=canonical,
                top_urls=serp_data["top_urls"],
                paa_questions=serp_data["paa_questions"],
                has_featured_snippet=serp_data["has_featured_snippet"],
                source="serp",
                collected_at=datetime.now(timezone.utc),
            )
        )

    return results

