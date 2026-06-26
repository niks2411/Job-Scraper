"""Job and schedule definitions for the salesforce pipeline."""

import dagster as dg
from ..schedule_config import get_daily_cron

salesforce_job = dg.define_asset_job(
    name="salesforce_job",
    selection=dg.AssetSelection.groups("salesforce"),
    description="Scrapes jobs from salesforce and persists them."
)

salesforce_schedule = dg.ScheduleDefinition(
    name="salesforce_schedule",
    job=salesforce_job,
    cron_schedule=get_daily_cron("salesforce"),
    description="Daily schedule for salesforce scraper."
)
