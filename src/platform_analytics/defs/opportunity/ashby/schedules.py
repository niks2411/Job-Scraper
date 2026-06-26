"""Job and schedule definitions for the ashby pipeline."""

import dagster as dg
from ..schedule_config import get_daily_cron

ashby_job = dg.define_asset_job(
    name="ashby_job",
    selection=dg.AssetSelection.groups("ashby"),
    description="Scrapes jobs from ashby and persists them."
)

ashby_schedule = dg.ScheduleDefinition(
    name="ashby_schedule",
    job=ashby_job,
    cron_schedule=get_daily_cron("ashby"),
    description="Daily schedule for ashby scraper."
)
