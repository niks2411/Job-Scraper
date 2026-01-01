import dagster as dg
import requests
from typing import List
from platform_analytics.defs.keyword_analysis.models import RawSignal
from platform_analytics.defs.keyword_analysis.utilities import now_utc, make_uuid_from_str
from google.oauth2 import service_account
from googleapiclient.discovery import build
from datetime import date, timedelta


GOOGLE_AUTOCOMPLETE_URL = "https://suggestqueries.google.com/complete/search"
REDDIT_SEARCH_URL = "https://www.reddit.com/search.json"
GSC_SCOPES = ["https://www.googleapis.com/auth/webmasters.readonly"]
SERVICE_ACCOUNT_FILE = "src/platform_analytics/defs/data/leoresume-a0d05a3fbd58.json"
SITE_URL = "sc-domain:meracareer.io"  # must exactly match GSC property
seed_keywords = ["resume ai"]


def previous_full_week_iso():
    today = date.today()
    this_monday = today - timedelta(days=today.weekday())
    last_monday = this_monday - timedelta(days=7)
    last_sunday = this_monday - timedelta(days=1)

    return (
        last_monday.strftime("%Y-%m-%d"),
        last_sunday.strftime("%Y-%m-%d"),
    )


def fetch_reddit_posts(keyword: str, limit: int = 10) -> List[dict]:
    params = {
        "q": keyword,
        "sort": "top",
        "t": "year",
        "limit": limit,
        "restrict_sr": False,
    }

    response = requests.get(
        REDDIT_SEARCH_URL,
        params=params,
        headers={
                "User-Agent": "meracareer-seo-bot/1.0"
            },
        timeout=10,
    )
    response.raise_for_status()

    data = response.json()
    posts = []

    for child in data["data"]["children"]:
        post = child["data"]
        posts.append(
            {
                "title": post.get("title"),
                "score": post.get("score", 0),
                "comments": post.get("num_comments", 0),
                "subreddit": post.get("subreddit"),
                "url": f"https://www.reddit.com{post.get('permalink')}",
                "created_utc": post.get("created_utc"),
            }
        )

    return posts


@dg.asset(group_name="keyword_analysis")
def gsc_raw() -> list[RawSignal]:
    signals = []

    credentials = service_account.Credentials.from_service_account_file(
        SERVICE_ACCOUNT_FILE,
        scopes=GSC_SCOPES,
    )

    service = build("searchconsole", "v1", credentials=credentials)
    start_date, end_date = previous_full_week_iso()

    request = {
        "startDate": start_date,
        "endDate": end_date,
        "dimensions": ["query", "page"],
        "rowLimit": 1000,
    }

    response = (
        service.searchanalytics()
        .query(siteUrl=SITE_URL, body=request)
        .execute()
    )

    rows = response.get("rows", [])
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
def trends_raw() -> list[RawSignal]:
    return [
        RawSignal(
            id=make_uuid_from_str("trends-1"),
            source="trends",
            created_at=now_utc(),
            payload={
                "keyword": "resume format",
                "interest_last_30d": [10, 12, 15, 18, 20],
                "related_queries": ["resume format 2025"],
            },
        )
    ]


@dg.asset(group_name="keyword_analysis")
def autocomplete_raw() -> list[RawSignal]:
    autocomplete_suggestions = []
    index = 0
    for seed_keyword in seed_keywords:
        params = {
            "client": "firefox",
            "q": seed_keyword,
        }

        response = requests.get(
            GOOGLE_AUTOCOMPLETE_URL,
            params=params,
            timeout=10,
            headers={
                "User-Agent": "Mozilla/5.0"  # important to avoid blocking
            },
        )

        response.raise_for_status()

        data = response.json()
        autocomplete_suggestions.append(
            RawSignal(
                id=make_uuid_from_str("auto-" + str(index)),
                source="autocomplete",
                created_at=now_utc(),
                payload={
                    "suggestions": data[1]
                },
            )
        )
        index = index + 1
    return [
    ]


@dg.asset(group_name="keyword_analysis")
def reddit_raw() -> list[RawSignal]:
    signals: List[RawSignal] = []

    for keyword in seed_keywords:
        posts = fetch_reddit_posts(keyword)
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
