"""Job and schedule definitions for the icims pipeline."""

import dagster as dg
from ..schedule_config import get_daily_cron

icims_job = dg.define_asset_job(
    name="icims_job",
    selection=dg.AssetSelection.groups("icims"),
    description="Scrapes jobs from icims and persists them."
)

icims_schedule = dg.ScheduleDefinition(
    name="icims_schedule",
    job=icims_job,
    cron_schedule=get_daily_cron("icims"),
    description="Daily schedule for icims scraper."
)
