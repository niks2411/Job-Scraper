"""Job and schedule definitions for the nvidia pipeline."""

import dagster as dg
from ..schedule_config import get_daily_cron

nvidia_job = dg.define_asset_job(
    name="nvidia_job",
    selection=dg.AssetSelection.groups("nvidia"),
    description="Scrapes jobs from nvidia and persists them."
)

nvidia_schedule = dg.ScheduleDefinition(
    name="nvidia_schedule",
    job=nvidia_job,
    cron_schedule=get_daily_cron("nvidia"),
    description="Daily schedule for nvidia scraper."
)
