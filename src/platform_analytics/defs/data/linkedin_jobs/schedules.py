"""Job and schedule definitions for the LinkedIn jobs pipeline.

Exposes jobs and schedules for Dagster auto-discovery.
"""

import dagster as dg

# Define the Job that targets the 'linkedin_jobs' asset group
linkedin_jobs_job = dg.define_asset_job(
    name="linkedin_jobs_job",
    selection=dg.AssetSelection.groups("linkedin_jobs"),
    description="Scrapes a single job role from LinkedIn and appends new listings to the master CSV.",
)

# Define the Schedule that triggers the job every 30 minutes
linkedin_jobs_schedule = dg.ScheduleDefinition(
    name="linkedin_jobs_schedule",
    job=linkedin_jobs_job,
    cron_schedule="*/30 * * * *",
    description="Cycles through target roles every 30 minutes.",
)
