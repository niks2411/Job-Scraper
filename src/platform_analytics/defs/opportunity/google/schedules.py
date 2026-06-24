"""Job and schedule definitions for the google pipeline."""

import dagster as dg
from ..schedule_config import get_daily_cron

google_job = dg.define_asset_job(
    name="google_job",
    selection=dg.AssetSelection.groups("google"),
    description="Scrapes jobs from google and persists them."
)

google_schedule = dg.ScheduleDefinition(
    name="google_schedule",
    job=google_job,
    cron_schedule=get_daily_cron("google"),
    description="Daily schedule for google scraper."
)
