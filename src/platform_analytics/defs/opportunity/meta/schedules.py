"""Job and schedule definitions for the meta pipeline."""

import dagster as dg
from ..schedule_config import get_daily_cron

meta_job = dg.define_asset_job(
    name="meta_job",
    selection=dg.AssetSelection.groups("meta"),
    description="Scrapes jobs from meta and persists them."
)

meta_schedule = dg.ScheduleDefinition(
    name="meta_schedule",
    job=meta_job,
    cron_schedule=get_daily_cron("meta"),
    description="Daily schedule for meta scraper."
)
