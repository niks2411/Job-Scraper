"""Job and schedule definitions for the workday pipeline."""

import dagster as dg
from ..schedule_config import get_daily_cron

workday_job = dg.define_asset_job(
    name="workday_job",
    selection=dg.AssetSelection.groups("workday"),
    description="Scrapes jobs from workday and persists them."
)

workday_schedule = dg.ScheduleDefinition(
    name="workday_schedule",
    job=workday_job,
    cron_schedule=get_daily_cron("workday"),
    description="Daily schedule for workday scraper."
)
