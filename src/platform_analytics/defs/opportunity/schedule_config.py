"""Centralized schedule configuration for daily job scraping pipelines.

Allows configuring the start time and stagger interval in a single place
(either via environment variables or code defaults).
"""

import os

# Configuration variables
# Modify these defaults or set them in the .env file.
START_HOUR = int(os.getenv("DAILY_SCRAPER_START_HOUR", "2"))
START_MINUTE = int(os.getenv("DAILY_SCRAPER_START_MINUTE", "0"))
INTERVAL_MINUTES = int(os.getenv("DAILY_SCRAPER_INTERVAL_MINUTES", "15"))

# The list of pipelines in order of execution (staggered by INTERVAL_MINUTES)
DAILY_PIPELINES = [
    "remotive",
    "remoteok",
    "arbeitnow",
    "amazon",
    "jobicy",
    "himalayas",
    "greenhouse",
    "lever",
    "ashby",
    "workable",
    "smartrecruiters",
    "themuse",
    "adzuna",
    "workday",
    "html_json_ld",
    "google",
    "teamtailor",
    "icims",
    "oracle",
    "microsoft",
    "meta",
    "salesforce",
    "nvidia",
]


def get_daily_cron(pipeline_name: str) -> str:
    """Calculates the daily cron expression (minute hour * * *) for a given daily pipeline.

    Staggers the start time using the pipeline's position in the ordered list.
    """
    if pipeline_name not in DAILY_PIPELINES:
        raise ValueError(
            f"Pipeline '{pipeline_name}' is not registered as a daily pipeline. "
            f"Valid daily pipelines: {DAILY_PIPELINES}"
        )

    idx = DAILY_PIPELINES.index(pipeline_name)
    total_offset_minutes = idx * INTERVAL_MINUTES

    # Compute target minute and hour, handling overflow of minutes/hours
    target_minute = (START_MINUTE + total_offset_minutes) % 60
    hour_offset = (START_MINUTE + total_offset_minutes) // 60
    target_hour = (START_HOUR + hour_offset) % 24

    return f"{target_minute} {target_hour} * * *"
