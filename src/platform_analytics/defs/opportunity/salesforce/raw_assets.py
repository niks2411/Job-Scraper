import dagster as dg
from .models import SalesforceRawJob
from .resources import SalesforceHttpClient

@dg.asset(group_name="salesforce")
def salesforce_raw_jobs() -> list[SalesforceRawJob]:
    """Dagster asset to fetch raw job listings from the Salesforce JSON endpoint."""
    client = SalesforceHttpClient()
    data = client.fetch_jobs()
    if not data:
        print("[salesforce_raw_jobs] No data returned from Salesforce endpoint.")
        return []
        
    report_entries = data.get("Report_Entry", [])
    print(f"[salesforce_raw_jobs] Fetched {len(report_entries)} jobs in Report_Entry.")
    
    raw_jobs = []
    for item in report_entries:
        job_id = item.get("Job_Requisition_Ref_ID", "")
        title = item.get("Job_Posting_Title", "")
        desc = item.get("Job_Description", "")
        loc = item.get("Job_Requisition_Primary_Location", "")
        
        countries_raw = item.get("Countries", [])
        countries = []
        if isinstance(countries_raw, list):
            countries = [str(c) for c in countries_raw]
        elif countries_raw:
            countries = [str(countries_raw)]
            
        regions_raw = item.get("Regions", [])
        regions = []
        if isinstance(regions_raw, list):
            regions = [str(r) for r in regions_raw]
        elif regions_raw:
            regions = [str(regions_raw)]
            
        emp_type = item.get("Employee_Type", "")
        remote_type = item.get("remoteType", "")
        posted_date = item.get("External_Job_Posting_Start_Date", "")
        apply_url = item.get("External_Job_Posting_Site", "")
        
        raw_jobs.append(
            SalesforceRawJob(
                job_id=str(job_id),
                title=str(title),
                description=str(desc),
                location=str(loc),
                countries=countries,
                regions=regions,
                employment_type=str(emp_type),
                remote_type=str(remote_type),
                posted_date=str(posted_date),
                apply_url=str(apply_url)
            )
        )
        
    print(f"[salesforce_raw_jobs] Yielded {len(raw_jobs)} raw jobs.")
    return raw_jobs
