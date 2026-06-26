"""Job and schedule definitions for the workable pipeline."""

import dagster as dg
from ..schedule_config import get_daily_cron

workable_job = dg.define_asset_job(
    name="workable_job",
    selection=dg.AssetSelection.groups("workable"),
    description="Scrapes jobs from workable and persists them."
)

workable_schedule = dg.ScheduleDefinition(
    name="workable_schedule",
    job=workable_job,
    cron_schedule=get_daily_cron("workable"),
    description="Daily schedule for workable scraper."
)
