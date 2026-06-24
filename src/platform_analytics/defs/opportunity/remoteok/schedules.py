"""Job and schedule definitions for the remoteok pipeline."""

import dagster as dg
from ..schedule_config import get_daily_cron

remoteok_job = dg.define_asset_job(
    name="remoteok_job",
    selection=dg.AssetSelection.groups("remoteok"),
    description="Scrapes jobs from remoteok and persists them."
)

remoteok_schedule = dg.ScheduleDefinition(
    name="remoteok_schedule",
    job=remoteok_job,
    cron_schedule=get_daily_cron("remoteok"),
    description="Daily schedule for remoteok scraper."
)
