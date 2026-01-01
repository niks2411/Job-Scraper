import dagster as dg

from google.oauth2 import service_account
from googleapiclient.discovery import build
from datetime import datetime, timezone
from typing import List
from platform_analytics.defs.keyword_analysis.models import RawSignal
import os
import requests


from platform_analytics.defs.resources import PaymentResource

sample_data_file = "src/platform_analytics/defs/data/sample_data.csv"
processed_data_file = "src/platform_analytics/defs/data/processed_data.csv"

# Call the stateDB to find out last execution state
# Read the transactions from last state and find out successfully completed transactions for meracareer.
# Associate transactions with userId.
# Save transaction in analytics DB with userId.
# Save execution state
# Write tests for code. 

@dg.asset
def processed_data(context, payment_resource: PaymentResource):
    connection = payment_resource.get_connection()
    cursor = connection.cursor()
    cursor.execute("SELECT * FROM product")

    rows = cursor.fetchall()  # list of tuples

    cursor.close()
    connection.close()

    context.log.info(f"Fetched {len(rows)} rows")
    print(rows)
    return "Data loaded successfully"

# ---------- CONFIG ----------
GSC_SCOPES = ["https://www.googleapis.com/auth/webmasters.readonly"]
SERVICE_ACCOUNT_FILE = "src/platform_analytics/defs/data/leoresume-a0d05a3fbd58.json"
SITE_URL = "sc-domain:meracareer.io"  # must exactly match GSC property


@dg.asset
def gsc_raw_test(context) -> List[RawSignal]:
    """
    Fetch keyword-level data from Google Search Console
    """

    credentials = service_account.Credentials.from_service_account_file(
        SERVICE_ACCOUNT_FILE,
        scopes=GSC_SCOPES,
    )

    service = build("searchconsole", "v1", credentials=credentials)

    request = {
        "startDate": "2025-12-01",
        "endDate": "2026-01-01",
        "dimensions": ["query", "page"],
        "rowLimit": 1000,
    }

    response = (
        service.searchanalytics()
        .query(siteUrl=SITE_URL, body=request)
        .execute()
    )

    rows = response.get("rows", [])
    context.log.info(f"Fetched {len(rows)} rows")
    print(rows)

    return []
