import requests
import json
import pandas as pd
from datetime import datetime, timedelta, timezone
from utils.auth import get_bearer_token
from utils.db import upsert_adf_metadata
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
    Discovers ADF activity metadata and produces a clean Lineage Fact DataFrame.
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
    if not end_iso:
        now = datetime.now(timezone.utc)
        end_iso = now.isoformat()

    payload = {
        "lastUpdatedAfter": start_iso,
        "lastUpdatedBefore": end_iso,
        "filters": [
            {"operand": "RunStart", "operator": "GreaterThan", "values": [start_iso]},
            {"operand": "RunStart", "operator": "LessThan", "values": [end_iso]}
        ]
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
            
        print(f"[ADF Ingest] Scanning {len(runs)} pipeline runs for lineage facts...")
    except Exception as e:
        print(f"[ADF Ingest] Error querying pipeline runs: {e}")
        return pd.DataFrame()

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

    for run in runs:
        run_id = run.get("runId")
        pipeline_name = run.get("pipelineName")
        run_start = run.get("runStart")
        status = run.get("status")
        
        # Fetch pipeline definition for source mapping
        pipe_def = _get_pipeline_definition(pipeline_name)
        activity_configs = {a['name']: a for a in pipe_def.get('properties', {}).get('activities', [])} if pipe_def else {}

        # Extract Trigger Type (Requirement 8)
        invoked_by = run.get("invokedBy", {})
        trigger_name = invoked_by.get("name")
        it = invoked_by.get("invokedByType", "Manual")
        
        if it == "PipelineReturnValue": trigger_type = "Pipeline"
        elif it == "ScheduleTrigger": trigger_type = "Schedule"
        elif trigger_name and trigger_name != "Manual": trigger_type = "Trigger"
        else: trigger_type = "Manual"
        
        if invoked_by.get("pipelineName"): trigger_type = "Pipeline"
        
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

            # Extract Sources from Pipeline Definition & Activity Log
            sources = []
            notebook_path = None
            config = activity_configs.get(act_name, {})
            
            # A. Check Inputs in Config
            for inp in config.get("inputs", []):
                ds_name = inp.get("referenceName")
                if ds_name:
                    # Try to find type from act_input or use generic
                    s_type = _derive_system(act_input.get("source", {}).get("type"))
                    sources.append(f"{s_type}:{ds_name}")

            # B. Check Lookup/GetMetadata specific sources
            if act_type in ["Lookup", "GetMetadata"]:
                ds = config.get("typeProperties", {}).get("dataset", {})
                ds_name = ds.get("referenceName")
                if ds_name:
                    sources.append(f"Metadata:{ds_name}")

            # C. Check for direct notebook path in config
            if act_type == "DatabricksNotebook":
                notebook_path = config.get("typeProperties", {}).get("notebookPath")

            # Extract job_run_id from Databricks activities
            job_run_id = None
            if "Databricks" in act_type:
                job_run_id = act_output.get("runId")

            fact = {
                "pipeline_name": pipeline_name,
                "pipeline_run_id": run_id,
                "pipeline_start": run_start,
                "pipeline_status": status,
                "trigger_type": trigger_type,
                "activity_name": act_name,
                "activity_type": act_type,
                "job_run_id": job_run_id,
                "notebook_path": notebook_path,
                "activity_status": act_status,
                "error_message": act_output.get("error", {}).get("message") or act_output.get("runError", {}).get("message") or act_output.get("failureMessage"),
                "sources": list(set(sources)), # Deduplicate
                "start_time": act.get("activityRunStart"),
                "end_time": act.get("activityRunEnd")
            }
            all_facts.append(fact)

            if job_run_id:
                print(f"[ADF Ingest] Linked ADF Activity '{act_name}' → Databricks Job Run '{job_run_id}'")
            if sources:
                print(f"[ADF Ingest] Activity '{act_name}' Sources: {', '.join(sources)}")

    return pd.DataFrame(all_facts)
