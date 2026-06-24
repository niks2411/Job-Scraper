"""Job and schedule definitions for the themuse pipeline."""

import dagster as dg
from ..schedule_config import get_daily_cron

themuse_job = dg.define_asset_job(
    name="themuse_job",
    selection=dg.AssetSelection.groups("themuse"),
    description="Scrapes jobs from themuse and persists them."
)

themuse_schedule = dg.ScheduleDefinition(
    name="themuse_schedule",
    job=themuse_job,
    cron_schedule=get_daily_cron("themuse"),
    description="Daily schedule for themuse scraper."
)
