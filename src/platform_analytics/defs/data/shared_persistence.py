"""Shared persistence utilities for unified job scraping output.

Appends clean job records from any source to a single unified CSV file.
"""

import csv
from datetime import datetime
import os

MASTER_CSV_PATH = os.path.abspath(
    os.path.join(
        os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(__file__)))),
        "output",
        "master_jobs.csv",
    )
)

FIELDNAMES = [
    "job_id",
    "title",
    "company",
    "location",
    "employment_type",
    "experience",
    "salary",
    "description",
    "apply_url",
    "source",
    "posted_at",
    "scraped_at",
]


def append_to_master_csv(jobs_data: list[dict], source_name: str) -> None:
    """Append a list of unified job dictionaries to the master CSV file.

    Performs deduplication by checking existing job IDs in the master CSV.
    """
    if not jobs_data:
        print(f"[persist_{source_name}_csv] No jobs to persist -- skipping.")
        return

    os.makedirs(os.path.dirname(MASTER_CSV_PATH), exist_ok=True)

    # Read existing job_ids to prevent duplicates
    existing_ids: set[str] = set()
    file_exists = os.path.exists(MASTER_CSV_PATH) and os.path.getsize(MASTER_CSV_PATH) > 0
    if file_exists:
        try:
            with open(MASTER_CSV_PATH, "r", newline="", encoding="utf-8") as fh:
                reader = csv.DictReader(fh)
                for row in reader:
                    if "job_id" in row and row["job_id"]:
                        existing_ids.add(row["job_id"])
        except Exception as exc:
            print(f"[persist_{source_name}_csv] Warning: Failed to read existing master CSV: {exc}")

    new_jobs = [j for j in jobs_data if j["job_id"] not in existing_ids]
    if not new_jobs:
        print(
            f"[persist_{source_name}_csv] All {len(jobs_data)} "
            f"jobs already exist in master CSV. Skipping."
        )
        return

    mode = "a" if file_exists else "w"
    with open(MASTER_CSV_PATH, mode, newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=FIELDNAMES, extrasaction="ignore")
        if not file_exists:
            writer.writeheader()
        for job in new_jobs:
            writer.writerow(job)

    print(
        f"[persist_{source_name}_csv] Wrote {len(new_jobs)} new jobs from '{source_name}' "
        f"to {MASTER_CSV_PATH} (Ignored {len(jobs_data) - len(new_jobs)} duplicates)"
    )
