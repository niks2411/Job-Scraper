"""Job and schedule definitions for the jobicy pipeline."""

import dagster as dg
from ..schedule_config import get_daily_cron

jobicy_job = dg.define_asset_job(
    name="jobicy_job",
    selection=dg.AssetSelection.groups("jobicy"),
    description="Scrapes jobs from jobicy and persists them."
)

jobicy_schedule = dg.ScheduleDefinition(
    name="jobicy_schedule",
    job=jobicy_job,
    cron_schedule=get_daily_cron("jobicy"),
    description="Daily schedule for jobicy scraper."
)
