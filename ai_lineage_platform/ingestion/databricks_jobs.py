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

def fetch_recent_runs(limit: int = 10) -> List[Dict]:
    """
    Fetches the absolute latest job runs via the REST API (Strictly Real-time).
    """
    token = DATABRICKS_CONFIG.get("token")
    host = DATABRICKS_CONFIG.get("host")
    
    if not token or not host:
        return []

    url = f"{host}/api/2.1/jobs/runs/list"
    headers = {"Authorization": f"Bearer {token}"}
    print(f"[Databricks Jobs] Fetching last {limit} runs (expand_tasks=true)...")
    params = {"limit": limit, "expand_tasks": "true"}

    try:
        response = requests.get(url, headers=headers, params=params, timeout=15)
        # If this fails, we want it to print the full error, NOT silence it
        if response.status_code != 200:
            print(f"[Databricks Jobs] API Warning: {response.status_code} - {response.text}")
        response.raise_for_status()
        data = response.json()
        return data.get("runs", [])
    except Exception as e:
        print(f"[Databricks Jobs] Error fetching recent runs: {e}")
        return []

def get_run_state(run_id: str) -> Dict[str, str]:
    """Fetches result state and message for a specific run."""
    token = DATABRICKS_CONFIG.get("token")
    host = DATABRICKS_CONFIG.get("host")
    
    if not token or not host or not run_id:
        return {}

    url = f"{host}/api/2.1/jobs/runs/get"
    headers = {"Authorization": f"Bearer {token}"}
    params = {"run_id": run_id}

    try:
        response = requests.get(url, headers=headers, params=params, timeout=10)
        # 404 means run not found, not critical error
        if response.status_code == 404: return {}
        response.raise_for_status()
        
        data = response.json()
        state = data.get("state", {})
        return {
            "result_state": state.get("result_state", "UNKNOWN"),
            "state_message": state.get("state_message", "")
        }
    except Exception as e:
        # print(f"[Databricks Jobs] Error fetching run {run_id}: {e}")
        return {}
