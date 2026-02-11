import time
import requests
import json
from typing import List
from config.settings import DATABRICKS_CONFIG

def _execute_sql(query: str) -> List[list]:
    """Helper to execute SQL via the Databricks SQL Warehouse API with polling."""
    token = DATABRICKS_CONFIG.get("token")
    host = DATABRICKS_CONFIG.get("host")
    warehouse_id = DATABRICKS_CONFIG.get("warehouse_id")
    
    if not token or not host or not warehouse_id:
        return []

    url = f"{host}/api/2.0/sql/statements"
    headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
    payload = {"statement": query, "warehouse_id": warehouse_id}

    try:
        response = requests.post(url, headers=headers, json=payload, timeout=60)
        response.raise_for_status()
        data = response.json()
        
        statement_id = data.get("statement_id")
        state = data.get("status", {}).get("state")
        
        # Polling Loop
        max_retries = 15
        retries = 0
        while state in ["PENDING", "RUNNING"] and retries < max_retries:
            time.sleep(2)
            poll_url = f"{host}/api/2.0/sql/statements/{statement_id}"
            response = requests.get(poll_url, headers=headers, timeout=60)
            response.raise_for_status()
            data = response.json()
            state = data.get("status", {}).get("state")
            retries += 1

        if state == "SUCCEEDED":
            return data.get("result", {}).get("data_array", [])
        else:
            print(f"[SQL Error] Query {statement_id} failed with state: {state}")
            return []
    except Exception as e:
        print(f"[SQL Exception] {e}")
        return []

def fetch_audit_job_runs(start_iso: str = None, end_iso: str = None) -> List[dict]:
    """Step 1: Extract execution graph and ADF tags from Audit logs logic."""
    where_clause = "WHERE service_name = 'jobs' AND action_name IN ('runStart', 'runSucceeded', 'runFailed')"
    if start_iso:
        where_clause += f" AND event_time >= '{start_iso}'"
    if end_iso:
        where_clause += f" AND event_time <= '{end_iso}'"

    # Use from_json to safely extract tags from the request_params['tags'] JSON string
    query = f"""
    SELECT 
        event_time,
        action_name,
        request_params['jobRunId'] AS job_run_id,
        request_params['jobId'] AS job_id,
        request_params['notebookPath'] AS notebook_path,
        request_params['runId'] AS run_id,
        request_params['taskKey'] AS task_key,
        from_json(request_params['tags'], 'map<string,string>')['AzureDataFactoryPipelineName'] AS adf_pipeline,
        from_json(request_params['tags'], 'map<string,string>')['AzureDataFactoryPipelineRunId'] AS adf_run_id,
        from_json(request_params['tags'], 'map<string,string>')['AzureDataFactoryActivityName'] AS adf_activity
    FROM system.access.audit
    {where_clause}
    ORDER BY event_time ASC
    LIMIT 10000
    """
    rows = _execute_sql(query)
    results = []
    for row in rows:
        results.append({
            "event_time": row[0],
            "action": row[1],
            "job_run_id": row[2],
            "job_id": row[3],
            "notebook_path": row[4],
            "run_id": row[5],
            "task_key": row[6],
            "adf_pipeline": row[7],
            "adf_run_id": row[8],
            "adf_activity": row[9]
        })
    return results

def fetch_table_writes(start_iso: str = None, end_iso: str = None) -> List[dict]:
    """Phase A: Extract recent Task -> UC Tables mapping (Including event_time)."""
    # Note: We fetch both TASK and JOB because UC sometimes clumps tasks under JOB
    where_clause = "WHERE entity_type IN ('TASK', 'JOB', 'NOTEBOOK', 'PIPELINE')"
    if start_iso:
        where_clause += f" AND event_time >= '{start_iso}'"
    if end_iso:
        where_clause += f" AND event_time <= '{end_iso}'"

    query = f"""
    SELECT 
        entity_run_id,
        target_table_full_name,
        entity_type,
        event_time
    FROM system.access.table_lineage
    {where_clause}
    ORDER BY event_time DESC
    LIMIT 10000
    """
    rows = _execute_sql(query)
    results = []
    for row in rows:
        results.append({
            "run_id": row[0],
            "table": row[1],
            "entity_type": row[2],
            "event_time": row[3]
        })
    return results

def fetch_latest_table_writes(table_names: List[str]) -> List[dict]:
    """Phase B: Fetch latest write facts for discovered tables."""
    if not table_names:
        return []
        
    # Format table names for SQL IN clause
    tables_str = ", ".join([f"'{t}'" for t in table_names])
    
    query = f"""
    SELECT 
        target_table_full_name,
        entity_run_id,
        entity_type,
        MAX(event_time) as last_write
    FROM system.access.table_lineage
    WHERE target_table_full_name IN ({tables_str})
    GROUP BY 1, 2, 3
    HAVING last_write = (
        SELECT MAX(event_time) 
        FROM system.access.table_lineage t2 
        WHERE t2.target_table_full_name = system.access.table_lineage.target_table_full_name
    )
    """
    rows = _execute_sql(query)
    results = []
    for row in rows:
        results.append({
            "table": row[0],
            "run_id": row[1],
            "entity_type": row[2],
            "last_write": row[3]
        })
    return results

def get_node_id_for_table(catalog: str, schema: str, table: str) -> str:
    return f"uc::{catalog}::{schema}::{table}"
