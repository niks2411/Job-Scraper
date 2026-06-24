"""Job and schedule definitions for the remotive pipeline."""

import dagster as dg
from ..schedule_config import get_daily_cron

remotive_job = dg.define_asset_job(
    name="remotive_job",
    selection=dg.AssetSelection.groups("remotive"),
    description="Scrapes jobs from remotive and persists them."
)

remotive_schedule = dg.ScheduleDefinition(
    name="remotive_schedule",
    job=remotive_job,
    cron_schedule=get_daily_cron("remotive"),
    description="Daily schedule for remotive scraper."
)
