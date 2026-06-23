import time
import random
from typing import List
from dagster import asset
from datetime import datetime, timezone
from platform_analytics.defs.keyword_analysis.models import SerpSignal, KeywordRecord
from platform_analytics.defs.keyword_analysis.utilities import canonicalize
from platform_analytics.defs.keyword_analysis.client.duckduckgo import fetch_search_engine_page_results


def infer_paa_questions(keyword: str) -> list[str]:
    """
    Heuristic PAA-style questions
    (works surprisingly well for product/SEO discovery)
    """
    return [
        f"What is {keyword}?",
        f"How does {keyword} work?",
        f"Is {keyword} worth it?",
        f"Best {keyword} in 2025",
    ]


@asset(deps=["normalized_keywords"])
def serp_candidates(
    normalized_keywords: List[KeywordRecord],
) -> List[str]:
    """
    Select a small, high-signal set of keywords for SERP probing.
    """

    candidates = []

    for kw in normalized_keywords:
        sources = kw.raw_sources.keys()

        # Strong multi-source signal
        if len(sources) >= 2:
            candidates.append(kw.canonical)

        # GSC keywords are always worth checking
        elif "gsc" in sources:
            candidates.append(kw.canonical)

        # Reddit + Autocomplete combo
        elif "reddit" in sources and "autocomplete" in sources:
            candidates.append(kw.canonical)

    # De-duplicate & cap
    unique = list(dict.fromkeys(candidates))

    # Hard cap to stay safe
    return unique[:50]


@asset(deps=["serp_candidates"])
def serp_signals(context, serp_candidates: list[str]) -> list[SerpSignal]:
    context.log.info(f"Got keywords for processing {serp_candidates}")

    results: List[SerpSignal] = []

    for kw in serp_candidates:
        try:
            keyword = kw
            canonical = canonicalize(keyword)
            top_urls, has_featured_snippet = fetch_search_engine_page_results(keyword)

            serp_data = {
                "top_urls": top_urls,
                "paa_questions": infer_paa_questions(keyword),
                "has_featured_snippet": has_featured_snippet,
            }

            context.log.info(f"{serp_data}")
            results.append(
                SerpSignal(
                    keyword=keyword,
                    canonical=canonical,
                    top_urls=serp_data["top_urls"],
                    paa_questions=serp_data["paa_questions"],
                    has_featured_snippet=serp_data["has_featured_snippet"],
                    source="duckduckgo",
                    collected_at=datetime.now(timezone.utc),
                )
            )
        except Exception as e:
            context.log.error(f"[serp] failed for '{kw}': {e}")
            wait = random.uniform(5, 10)
            context.log.info(f"Waiting for {wait} to avoid rate limit")
            time.sleep(wait)

    return results
