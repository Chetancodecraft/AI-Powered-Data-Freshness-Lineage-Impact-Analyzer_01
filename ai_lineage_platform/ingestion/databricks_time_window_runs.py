import requests
import json
import pandas as pd
from datetime import datetime, timedelta, timezone
from typing import Optional

def _to_unix_ms(iso_str: str) -> int:
    """Converts ISO UTC string to Unix milliseconds."""
    dt = datetime.fromisoformat(iso_str.replace('Z', '+00:00'))
    return int(dt.timestamp() * 1000)

def _to_iso_utc(unix_ms: Optional[int]) -> str:
    """Converts Unix milliseconds to ISO UTC string."""
    if not unix_ms: return "N/A"
    return datetime.fromtimestamp(unix_ms / 1000, tz=timezone.utc).isoformat()

def fetch_databricks_runs_in_window(start_time_iso: str, end_time_iso: str, config: dict, buffer_mins: int = 10) -> pd.DataFrame:
    """
    Fetches Databricks job runs that started within a buffered time window of an ADF activity.
    
    Args:
        start_time_iso: ADF activity start time (ISO UTC)
        end_time_iso: ADF activity end time (ISO UTC)
        config: Databricks config (host, token)
        buffer_mins: Minutes to buffer the window (default 10)
        
    Returns:
        pd.DataFrame: Normalized Databricks runs and tasks.
    """
    host = config.get("host")
    token = config.get("token")
    
    if not host or not token:
        print("[Databricks] CRITICAL: Workspace URL or PAT missing.")
        return pd.DataFrame()

    # 1. Define buffered window
    start_dt = datetime.fromisoformat(start_time_iso.replace('Z', '+00:00'))
    end_dt = datetime.fromisoformat(end_time_iso.replace('Z', '+00:00'))
    
    window_start_ms = int((start_dt - timedelta(minutes=buffer_mins)).timestamp() * 1000)
    window_end_ms = int((end_dt + timedelta(minutes=buffer_mins)).timestamp() * 1000)
    
    print(f"[Databricks] Searching runs between {_to_iso_utc(window_start_ms)} and {_to_iso_utc(window_end_ms)}")

    # 2. Call Databricks API
    # Note: Jobs API 2.1 /runs/list supports start_time_from and start_time_to
    endpoint = f"{host}/api/2.1/jobs/runs/list"
    headers = {"Authorization": f"Bearer {token}"}
    params = {
        "start_time_from": window_start_ms,
        "start_time_to": window_end_ms,
        "expand_tasks": "true"
    }

    try:
        response = requests.get(endpoint, headers=headers, params=params, timeout=15)
        response.raise_for_status()
        runs_data = response.json().get("runs", [])
        print(f"[Databricks] API returned {len(runs_data)} runs in this window.")
    except Exception as e:
        print(f"[Databricks] API Error: {e}")
        return pd.DataFrame()

    # 3. Normalize & Flatten
    extracted_facts = []
    for run in runs_data:
        tasks = run.get("tasks", [])
        job_id = run.get("job_id")
        run_id = run.get("run_id")
        
        if not tasks:
            # Handle single-task or legacy format
            tasks = [run]

        for task in tasks:
            # Extract notebook path (prioritize task-level)
            nb_path = task.get("notebook_task", {}).get("notebook_path") or \
                      run.get("notebook_task", {}).get("notebook_path") or "N/A"
            
            # Use task-level times if available, else run-level
            t_start = task.get("start_time") or run.get("start_time")
            t_end = task.get("end_time") or run.get("end_time")
            status = task.get("state", {}).get("result_state") or run.get("state", {}).get("result_state") or "UNKNOWN"

            extracted_facts.append({
                "job_id": job_id,
                "run_id": run_id,
                "task_key": task.get("task_key", "main"),
                "notebook_path": nb_path,
                "run_start_time": _to_iso_utc(t_start),
                "run_end_time": _to_iso_utc(t_end),
                "run_status": status,
                "run_page_url": run.get("run_page_url"),
                "error_message": task.get("state", {}).get("state_message") or run.get("state", {}).get("state_message") or ""
            })

    df = pd.DataFrame(extracted_facts)
    if not df.empty:
        print(f"[Databricks] Discovered {len(df)} task/run facts matching window.")
    return df

# Example API Response Assumption:
# {
#   "runs": [
#     {
#       "job_id": 123,
#       "run_id": 456,
#       "start_time": 1700000000000,
#       "notebook_task": {"notebook_path": "/Users/dev/lineage_test"},
#       "state": {"result_state": "SUCCESS"}
#     }
#   ]
# }
