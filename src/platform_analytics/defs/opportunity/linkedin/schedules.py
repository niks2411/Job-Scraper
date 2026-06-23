"""Job and schedule definitions for the LinkedIn pipeline."""

import dagster as dg

linkedin_job = dg.define_asset_job(
    name="linkedin_job",
    selection=dg.AssetSelection.groups("linkedin"),
    description="Scrapes a single job role from LinkedIn and persists new listings.",
)

linkedin_schedule = dg.ScheduleDefinition(
    name="linkedin_schedule",
    job=linkedin_job,
    cron_schedule="*/30 * * * *",
    description="Cycles through target roles every 30 minutes.",
)
