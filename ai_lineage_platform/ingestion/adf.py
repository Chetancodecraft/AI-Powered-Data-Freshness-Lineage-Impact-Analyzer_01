import requests
import json
import pandas as pd
from datetime import datetime, timedelta, timezone
from utils.auth import get_bearer_token
from utils.db import upsert_adf_metadata
from core.lineage.normalization import normalize_run_id
from config.settings import ADF_DEBUG_MODE

def _derive_system(type_str: str) -> str:
    """Derives the system name from ADF source/sink type strings."""
    if not type_str: return "Unknown"
    ts = type_str.lower()
    if "delimitedtext" in ts or "blob" in ts or "filesystem" in ts: return "ADLS"
    if "sql" in ts: return "AzureSQL"
    if "databricks" in ts: return "Databricks"
    if "executepipeline" in ts: return "ADF_SubPipeline"
    return type_str

def _categorize_error(msg: str) -> str:
    """Categorizes raw error messages into high-level lineage categories."""
    if not msg: return "None"
    msg_l = msg.lower()
    if any(k in msg_l for k in ["notfound", "pathnotfound", "filenotfound"]): return "FileNotFound"
    if any(k in msg_l for k in ["unauthorized", "accessdenied", "forbidden", "auth"]): return "AuthError"
    if any(k in msg_l for k in ["schema", "column", "mapping", "type"]): return "SchemaError"
    return "Unknown"

def fetch_adf_pipeline_activity_runs(config, start_iso: str = None, end_iso: str = None):
    """
    Discovers ALL ADF pipeline runs (Manual, Scheduled, Triggered) and applies
    stability filtering post-ingestion.
    """
    sub = config.get("subscription_id")
    rg = config.get("resource_group")
    factory = config.get("factory_name")
    
    try:
        token = get_bearer_token(config)
    except Exception as e:
        print(f"[ADF Ingest] {e}")
        return pd.DataFrame()

    headers = {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json"
    }

    base_url = f"https://management.azure.com/subscriptions/{sub}/resourceGroups/{rg}/providers/Microsoft.DataFactory/factories/{factory}"
    query_url = f"{base_url}/queryPipelineRuns?api-version=2018-06-01"
    
    if not start_iso:
        now = datetime.now(timezone.utc)
        start_iso = (now - timedelta(hours=48)).isoformat()
    # Requirement 1 & 2: Fetch ALL runs (Manual, Scheduled, Reruns)
    # Using lastUpdated filter ensures we don't miss runs that started before the window
    # but were updated during it.
    payload = {
        "lastUpdatedAfter": start_iso,
        "lastUpdatedBefore": end_iso,
        "filters": [], 
        "orderBy": [{"orderBy": "RunStart", "order": "DESC"}]
    }
    
    runs = []
    try:
        while True:
            response = requests.post(query_url, headers=headers, json=payload, timeout=15)
            response.raise_for_status()
            data = response.json()
            runs.extend(data.get("value", []))
            
            next_link = data.get("nextLink")
            if not next_link:
                break
            query_url = next_link
            
        print(f"[ADF Ingest] Fetched {len(runs)} raw pipeline runs from window.")
    except Exception as e:
        print(f"[ADF Ingest] Error querying pipeline runs: {e}")
        return pd.DataFrame()

    # Requirement 2: Fix Window Cutoff Bug with Stability Filter
    # ignore runs where lastUpdated > now() - stability_window (default 10m)
    now_utc = datetime.now(timezone.utc)
    stability_minutes = 10
    stability_threshold = now_utc - timedelta(minutes=stability_minutes)
    
    stable_runs = []
    for run in runs:
        last_updated_str = run.get("lastUpdated")
        if not last_updated_str: continue
        
        last_updated = pd.to_datetime(last_updated_str, utc=True)
        if last_updated <= stability_threshold:
            stable_runs.append(run)
        else:
            if ADF_DEBUG_MODE:
                print(f"[ADF Ingest] Skipping unstable run {run.get('runId')} (Updated: {last_updated_str})")
    
    print(f"[ADF Ingest] Processing {len(stable_runs)} stable runs (Filtered by {stability_minutes}m stability window).")

    # Pipeline Definition Cache
    pipeline_cache = {}

    def _get_pipeline_definition(p_name):
        if p_name in pipeline_cache: return pipeline_cache[p_name]
        try:
            pipe_url = f"{base_url}/pipelines/{p_name}?api-version=2018-06-01"
            p_resp = requests.get(pipe_url, headers=headers, timeout=10)
            p_resp.raise_for_status()
            pipeline_cache[p_name] = p_resp.json()
            return pipeline_cache[p_name]
        except:
            return None

    all_facts = []

    for run in stable_runs:
        run_id = run.get("runId")
        pipeline_name = run.get("pipelineName")
        run_start = run.get("runStart")
        status = run.get("status")
        
        # Requirement 1 & 9: Telemetry & Logging
        invoked_by = run.get("invokedBy", {})
        run_type = invoked_by.get("invokedByType", "Manual")
        last_updated = run.get("lastUpdated")
        
        print(f"[ADF] Detected pipeline run: {pipeline_name} | {run_id} | {run_type} | {status}")
        
        # Determine Display Trigger Type (Requirement: Manual, Schedule, Tumbling, Event)
        it = invoked_by.get("invokedByType", "Manual")
        trigger_name = invoked_by.get("name")
        
        if it == "PipelineReturnValue": trigger_type = "Pipeline"
        elif it == "ScheduleTrigger": trigger_type = "Schedule"
        elif it == "TumblingWindowTrigger": trigger_type = "TumblingWindow"
        elif it == "BlobEventsTrigger" or it == "CustomEventsTrigger": trigger_type = "Event"
        elif trigger_name and trigger_name != "Manual": trigger_type = "Trigger"
        else: trigger_type = "Manual"
        
        # Fetch pipeline definition for source mapping
        pipe_def = _get_pipeline_definition(pipeline_name)
        activity_configs = {a['name']: a for a in pipe_def.get('properties', {}).get('activities', [])} if pipe_def else {}

        # 2. Query Activity Runs
        activity_url = f"{base_url}/pipelineruns/{run_id}/queryActivityRuns?api-version=2018-06-01"
        act_payload = {"lastUpdatedAfter": start_iso, "lastUpdatedBefore": end_iso}
        
        try:
            act_response = requests.post(activity_url, headers=headers, json=act_payload, timeout=15)
            act_response.raise_for_status()
            activities = act_response.json().get("value", [])
        except Exception:
            continue

        for act in activities:
            act_type = act.get("activityType", "")
            act_name = act.get("activityName", "Unknown")
            act_output = act.get("output") or {}
            act_input = act.get("input") or {}
            act_status = act.get("status")

            # Priority-based Extraction (Requirement 1, 2, 3)
            job_run_id = None
            if "Databricks" in act_type:
                # 1. Direct output.runId
                job_run_id = act_output.get("runId")
                
                # 2. Parse from runPageUrl
                if not job_run_id:
                    url = act_output.get("runPageUrl")
                    if url:
                        job_run_id = normalize_run_id(url)
                
                # 3. Parse from error message
                if not job_run_id:
                    err_msg = act_output.get("error", {}).get("message", "")
                    if "adb-" in err_msg and "/run/" in err_msg:
                        job_run_id = normalize_run_id(err_msg)
                
                # Normalize (Requirement 4)
                job_run_id = normalize_run_id(job_run_id)

                if not job_run_id:
                    print(f"[ADF Ingest] WARNING: Activity '{act_name}' (ID: {act.get('activityRunId')}) missing runId. Observability preserved.")

            fact = {
                "pipeline_name": pipeline_name,
                "pipeline_run_id": run_id, # Normalized later
                "pipeline_start": run_start,
                "last_updated": last_updated,
                "invoked_by": run_type,
                "trigger_type": trigger_type,
                "activity_name": act_name,
                "activity_type": act_type,
                "activity_run_id": act.get("activityRunId"),
                "activity_status": act_status,
                "job_run_id": job_run_id, # Already normalized string or None
                "notebook_path": activity_configs.get(act_name, {}).get("typeProperties", {}).get("notebookPath"),
                "error_message": act_output.get("error", {}).get("message"),
                "sources": [],
                "start_time": act.get("activityRunStart"),
                "end_time": act.get("activityRunEnd"),
                "window_start": act_input.get("windowStartTime"),
                "window_end": act_input.get("windowEndTime")
            }
            all_facts.append(fact)

            if job_run_id:
                print(f"[ADF Ingest] Linked ADF Activity '{act_name}' → Databricks Job Run '{job_run_id}'")

    # Return CLEAN DataFrame
    df = pd.DataFrame(all_facts)
    if not df.empty:
        df['job_run_id'] = df['job_run_id'].apply(normalize_run_id)
        df['pipeline_run_id'] = df['pipeline_run_id'].apply(normalize_run_id)
    
    return df

def list_all_pipelines(config):
    """Fetches a list of all pipeline names in the factory."""
    token = config.get("bearer_token")
    sub = config.get("subscription_id")
    rg = config.get("resource_group")
    factory = config.get("factory_name")
    
    if not token or not sub: return []
    
    url = f"https://management.azure.com/subscriptions/{sub}/resourceGroups/{rg}/providers/Microsoft.DataFactory/factories/{factory}/pipelines?api-version=2018-06-01"
    headers = {"Authorization": f"Bearer {token}"}
    
    try:
        response = requests.get(url, headers=headers, timeout=10)
        response.raise_for_status()
        return [p['name'] for p in response.json().get('value', [])]
    except:
        return []
def get_pipeline_run(config, run_id: str):
    """Fetches a specific pipeline run by ID (Fast lookup)."""
    sub = config.get("subscription_id")
    rg = config.get("resource_group")
    factory = config.get("factory_name")
    
    try:
        token = get_bearer_token(config)
        url = f"https://management.azure.com/subscriptions/{sub}/resourceGroups/{rg}/providers/Microsoft.DataFactory/factories/{factory}/pipelineruns/{run_id}?api-version=2018-06-01"
        resp = requests.get(url, headers={"Authorization": f"Bearer {token}"}, timeout=10)
        resp.raise_for_status()
        return resp.json()
    except Exception as e:
        # print(f"[ADF Ingest] Error fetching run {run_id}: {e}")
        return None
