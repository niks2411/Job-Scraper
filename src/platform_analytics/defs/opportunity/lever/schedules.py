"""Job and schedule definitions for the lever pipeline."""

import dagster as dg
from ..schedule_config import get_daily_cron

lever_job = dg.define_asset_job(
    name="lever_job",
    selection=dg.AssetSelection.groups("lever"),
    description="Scrapes jobs from lever and persists them."
)

lever_schedule = dg.ScheduleDefinition(
    name="lever_schedule",
    job=lever_job,
    cron_schedule=get_daily_cron("lever"),
    description="Daily schedule for lever scraper."
)
