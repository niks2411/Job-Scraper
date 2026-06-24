"""Job and schedule definitions for the microsoft pipeline."""

import dagster as dg
from ..schedule_config import get_daily_cron

microsoft_job = dg.define_asset_job(
    name="microsoft_job",
    selection=dg.AssetSelection.groups("microsoft"),
    description="Scrapes jobs from microsoft and persists them."
)

microsoft_schedule = dg.ScheduleDefinition(
    name="microsoft_schedule",
    job=microsoft_job,
    cron_schedule=get_daily_cron("microsoft"),
    description="Daily schedule for microsoft scraper."
)
