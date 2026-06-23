import requests
from google.oauth2 import service_account
from googleapiclient.discovery import build
from platform_analytics.defs.keyword_analysis.utilities import previous_full_week_iso
from pytrends.request import TrendReq
from typing import List


GOOGLE_AUTOCOMPLETE_URL = "https://suggestqueries.google.com/complete/search"
SERVICE_ACCOUNT_FILE = "src/platform_analytics/defs/data/leoresume-a0d05a3fbd58.json"
SITE_URL = "sc-domain:meracareer.io"
GSC_SCOPES = ["https://www.googleapis.com/auth/webmasters.readonly"]


def fetch_google_search_console_data():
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

    return response.get("rows", [])


def fetch_google_trends_data(keyword: str):
    pytrends = TrendReq(
        hl="en-US",
        tz=330,
    )
    pytrends.build_payload(
        kw_list=[keyword],
        timeframe="today 1-m",  # last 30 days
        geo="",  # worldwide
    )

    interest_df = pytrends.interest_over_time()

    if interest_df.empty:
        return []

    interest_last_30d = (
        interest_df[keyword]
        .fillna(0)
        .astype(int)
        .tolist()
    )

    related = pytrends.related_queries()
    related_queries: List[str] = []

    if keyword in related:
        top_df = related[keyword].get("top")
        rising_df = related[keyword].get("rising")

        if top_df is not None:
            related_queries.extend(
                top_df["query"].head(5).tolist()
            )

        if rising_df is not None:
            related_queries.extend(
                rising_df["query"].head(5).tolist()
            )

    related_queries = list(set(related_queries))
    return related_queries, interest_last_30d


def fetch_autocomplete_suggestions(keyword: str):
    params = {
        "client": "firefox",
        "q": keyword,
    }

    response = requests.get(
        GOOGLE_AUTOCOMPLETE_URL,
        params=params,
        timeout=10,
        headers={
            "User-Agent": "Mozilla/5.0"
        },
    )

    response.raise_for_status()

    data = response.json()
    return data[1]
