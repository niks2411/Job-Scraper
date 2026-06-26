"""Job and schedule definitions for the himalayas pipeline."""

import dagster as dg
from ..schedule_config import get_daily_cron

himalayas_job = dg.define_asset_job(
    name="himalayas_job",
    selection=dg.AssetSelection.groups("himalayas"),
    description="Scrapes jobs from himalayas and persists them."
)

himalayas_schedule = dg.ScheduleDefinition(
    name="himalayas_schedule",
    job=himalayas_job,
    cron_schedule=get_daily_cron("himalayas"),
    description="Daily schedule for himalayas scraper."
)
