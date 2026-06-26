"""Job and schedule definitions for the html_json_ld pipeline."""

import dagster as dg
from ..schedule_config import get_daily_cron

html_json_ld_job = dg.define_asset_job(
    name="html_json_ld_job",
    selection=dg.AssetSelection.groups("html_json_ld"),
    description="Scrapes jobs from html_json_ld and persists them."
)

html_json_ld_schedule = dg.ScheduleDefinition(
    name="html_json_ld_schedule",
    job=html_json_ld_job,
    cron_schedule=get_daily_cron("html_json_ld"),
    description="Daily schedule for html_json_ld scraper."
)
