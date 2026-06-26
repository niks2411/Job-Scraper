"""Job and schedule definitions for the amazon pipeline."""

import dagster as dg
from ..schedule_config import get_daily_cron

amazon_job = dg.define_asset_job(
    name="amazon_job",
    selection=dg.AssetSelection.groups("amazon"),
    description="Scrapes jobs from amazon and persists them."
)

amazon_schedule = dg.ScheduleDefinition(
    name="amazon_schedule",
    job=amazon_job,
    cron_schedule=get_daily_cron("amazon"),
    description="Daily schedule for amazon scraper."
)
