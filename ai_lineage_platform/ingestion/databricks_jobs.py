import requests
from typing import List, Dict
from config.settings import DATABRICKS_CONFIG

def fetch_databricks_jobs() -> List[Dict]:
    """
    Fetches all jobs from the Databricks workspace.
    """
    token = DATABRICKS_CONFIG.get("token")
    host = DATABRICKS_CONFIG.get("host")
    
    if not token or not host:
        return []

    url = f"{host}/api/2.1/jobs/list"
    headers = {"Authorization": f"Bearer {token}"}
    
    all_jobs = []
    has_more = True
    offset = 0
    limit = 25

    try:
        while has_more:
            params = {"offset": offset, "limit": limit}
            response = requests.get(url, headers=headers, params=params, timeout=20)
            response.raise_for_status()
            data = response.json()
            
            jobs = data.get("jobs", [])
            all_jobs.extend(jobs)
            
            has_more = data.get("has_more", False)
            if has_more:
                offset += limit
            else:
                break
                
        return all_jobs
    except Exception as e:
        print(f"[Databricks Jobs] Error fetching jobs: {e}")
        return []
