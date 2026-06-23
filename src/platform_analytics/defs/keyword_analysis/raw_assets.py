import dagster as dg
import requests
import time
import random
from typing import List
from platform_analytics.defs.keyword_analysis.models import RawSignal
from platform_analytics.defs.keyword_analysis.utilities import now_utc, make_uuid_from_str
from platform_analytics.defs.keyword_analysis.client.reddit import fetch_reddit_posts
from platform_analytics.defs.keyword_analysis.client.google import fetch_google_search_console_data, \
    fetch_google_trends_data, fetch_autocomplete_suggestions


GOOGLE_AUTOCOMPLETE_URL = "https://suggestqueries.google.com/complete/search"
REDDIT_SUBREDDIT_SEARCH_URL = "https://www.reddit.com/r/{subreddit}/search.json"
seed_keywords = [
    # core offering / brand + vision
    "resume builder",
    "best resume format 2026",
    "resume optimization tips",
    "how to pass ATS systems",
    "resume keywords list",
    "resume builder online free",
    "AI resume optimizer",
    "professional resume examples",
    "cv templates 2026",
    "career advice for job seekers",

    # job search trends & market intent
    "remote job search strategies",
    "hybrid work resume tips",
    "skills based hiring trend 2025",
    "AI in job applications",
    "job search checklist",
    "career growth tips",
    "interview preparation guide",

    # competitor influenced
    "AI resume builder Careerflow",
    "resume makeover service",
    "AI career tools",
    "resume score checker",
    "LinkedIn profile optimization",
    "ATS resume optimization tool",
    "job tracking tools",

    # ATS / recruiter visible keywords
    "action verbs for resume",
    "resume keywords to include",
    "hard skills list for resume",
    "soft skills list resume",
    "quantifiable achievements resume",
    "resume summary examples",

    # Reddit / community trending input
    "resume keyword scanner",
    "best ATS tools free",
    "job search reddit tips",
    "resume optimization reddit",
    "job interview resume hacks",
    "how to improve resume keywords",
    "resume tips for freshers",
]
subreddits = ["resumes", "ResumeExperts", "interviewpreparations", "jobsearchhacks"]


@dg.asset(group_name="keyword_analysis")
def gsc_raw() -> list[RawSignal]:
    signals = []
    rows = fetch_google_search_console_data()
    for row in rows:
        query = row["keys"][0]
        signals.append(
            RawSignal(
                id=make_uuid_from_str(f"gsc:{query}"),
                source="gsc",
                created_at=now_utc(),
                payload={
                    "query": query,
                    "impressions": int(row.get("impressions", 0)),
                    "clicks": int(row.get("clicks", 0)),
                    "avg_position": float(row.get("position")),
                },
            )
        )
    return signals


@dg.asset(group_name="keyword_analysis")
def trends_raw(context) -> List[RawSignal]:
    signals: List[RawSignal] = []

    for keyword in seed_keywords:
        try:
            related_queries, interest_last_30d = fetch_google_trends_data(keyword)
            context.log.info(f"Fetched google trends data {related_queries}, interest last 30 days {interest_last_30d}")
            wait = random.uniform(5, 10)
            context.log.info(f"Waiting for {wait} to avoid rate limit")
            time.sleep(wait)
            signals.append(
                RawSignal(
                    id=make_uuid_from_str(f"trends:{keyword}"),
                    source="trends",
                    created_at=now_utc(),
                    payload={
                        "keyword": keyword,
                        "interest_last_30d": interest_last_30d,
                        "related_queries": related_queries,
                    },
                )
            )

        except Exception as e:
            context.log.error(f"[trends_raw] failed for '{keyword}': {e}")
            wait = random.uniform(5, 10)
            context.log.info(f"Waiting for {wait} to avoid rate limit")
            time.sleep(wait)

    return signals


@dg.asset(group_name="keyword_analysis")
def autocomplete_raw() -> list[RawSignal]:
    autocomplete_suggestions = []
    index = 0
    for seed_keyword in seed_keywords:
        suggestions = fetch_autocomplete_suggestions(seed_keyword)
        autocomplete_suggestions.append(
            RawSignal(
                id=make_uuid_from_str("auto-" + str(index)),
                source="autocomplete",
                created_at=now_utc(),
                payload={
                    "suggestions": suggestions
                },
            )
        )
        index = index + 1
    return [
    ]


@dg.asset(group_name="keyword_analysis")
def reddit_raw(context) -> list[RawSignal]:
    signals: List[RawSignal] = []

    for subreddit in subreddits:
        for keyword in seed_keywords:
            posts = fetch_reddit_posts(context.log, subreddit, keyword)
            context.log.info(f"Fetched reddit data{posts}")
            wait = random.uniform(5, 10)
            context.log.info(f"Waiting for {wait} to avoid rate limit")
            time.sleep(wait)
            if not posts:
                continue
            signals.append(
                RawSignal(
                    id=make_uuid_from_str(f"reddit:{keyword}"),
                    source="reddit",
                    created_at=now_utc(),
                    payload={
                        "keyword": keyword,
                        "posts": posts,
                    },
                )
            )

    return signals
