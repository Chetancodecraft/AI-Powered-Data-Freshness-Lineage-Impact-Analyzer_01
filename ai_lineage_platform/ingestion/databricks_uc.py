import time
import requests
import json
from typing import List
from config.settings import DATABRICKS_CONFIG
from core.lineage.normalization import normalize_run_id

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
        response = requests.post(url, headers=headers, json=payload, timeout=120)
        response.raise_for_status()
        data = response.json()
        
        statement_id = data.get("statement_id")
        state = data.get("status", {}).get("state")
        
        # Polling Loop
        max_retries = 30 # Increased retries
        retries = 0
        while state in ["PENDING", "RUNNING"] and retries < max_retries:
            time.sleep(2)
            poll_url = f"{host}/api/2.0/sql/statements/{statement_id}"
            response = requests.get(poll_url, headers=headers, timeout=120)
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

def fetch_execution_graph(start_iso: str = None, end_iso: str = None) -> List[dict]:
    """
    Phase B: Extract robust execution hierarchy (Job -> Task -> Notebook).
    Handles:
    1. Parent-Child relationships (Nested Runs)
    2. ADF Tags (The Link)
    3. Status & Timing
    """
    where_clause = "WHERE service_name = 'jobs' AND action_name IN ('runStart', 'runSucceeded', 'runFailed')"
    if start_iso: where_clause += f" AND event_time >= '{start_iso}'"
    if end_iso: where_clause += f" AND event_time <= '{end_iso}'"

    # We fetch raw fields and parse them carefully
    query = f"""
    SELECT 
        event_time,
        action_name,
        request_params['jobRunId'] AS job_run_id,  -- Top level run ID
        request_params['runId'] AS run_id,         -- Actual Task/Run ID
        request_params['jobId'] AS job_id,
        request_params['notebookPath'] AS notebook_path,
        request_params['taskKey'] AS task_key,
        
        -- Parent linkage for nested runs
        request_params['parentRunId'] AS parent_run_id,
        
        -- ADF Tags for Linking (Crucial)
        from_json(request_params['tags'], 'map<string,string>')['AzureDataFactoryPipelineName'] AS adf_pipeline,
        from_json(request_params['tags'], 'map<string,string>')['AzureDataFactoryPipelineRunId'] AS adf_run_id,
        from_json(request_params['tags'], 'map<string,string>')['AzureDataFactoryActivityName'] AS adf_activity,
        from_json(request_params['tags'], 'map<string,string>')['AzureDataFactoryActivityRunId'] AS adf_act_run_id
    FROM system.access.audit
    {where_clause}
    ORDER BY event_time ASC
    LIMIT 20000
    """
    rows = _execute_sql(query)
    results = []
    
    for row in rows:
        # Standardized "Execution" Schema
        results.append({
            "event_time": row[0],
            "action": row[1], # runStart / runSucceeded / runFailed
            "job_run_id": normalize_run_id(row[2]),  # The Root Job Run
            "task_run_id": normalize_run_id(row[3]), # The Specific Task/Sub-run
            "job_id": str(row[4]),
            "notebook_path": row[5],
            "task_key": row[6],
            "parent_run_id": normalize_run_id(row[7]),
            # Linkage Data
            "adf_pipeline": row[8],
            "adf_run_id": normalize_run_id(row[9]),
            "adf_activity": row[10],
            "adf_act_run_id": normalize_run_id(row[11])
        })
    return results

def fetch_table_writes(start_iso: str = None, end_iso: str = None) -> List[dict]:
    """PHASE C: Extract RAW Table Writes (N-to-N mapping)."""
    # Note: entity_run_id matches run_id from system.access.audit
    where_clause = "WHERE entity_type IN ('TASK', 'JOB', 'NOTEBOOK', 'PIPELINE')"
    if start_iso: where_clause += f" AND event_time >= '{start_iso}'"
    if end_iso: where_clause += f" AND event_time <= '{end_iso}'"

    query = f"""
    SELECT 
        entity_run_id,         -- This is the Link Key to Phase B (task_run_id)
        target_table_full_name,
        entity_type,
        event_time,
        source_table_full_name -- Capture Read/Write logic if available
    FROM system.access.table_lineage
    {where_clause}
    ORDER BY event_time DESC
    LIMIT 20000
    """
    rows = _execute_sql(query)
    results = []
    for row in rows:
        results.append({
            "task_run_id": normalize_run_id(row[0]), # Normalized Name
            "table_name": row[1],
            "entity_type": row[2],
            "write_time": row[3],
            "source_table": row[4]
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
            "run_id": normalize_run_id(row[1]),
            "entity_type": row[2],
            "last_write": row[3]
        })
    return results

def fetch_existing_tables() -> List[dict]:
    """Fetch current list of all tables with last_altered time for real-time verification."""
    # We query all tables across all catalogs/schemas reachable
    query = """
    SELECT 
        table_catalog || '.' || table_schema || '.' || table_name,
        last_altered
    FROM system.information_schema.tables
    """
    rows = _execute_sql(query)
    # Filter out None and return dict list
    return [{"table": row[0], "last_altered": row[1]} for row in rows if row[0]]

def fetch_lineage_graph(start_iso: str = None, end_iso: str = None) -> List[dict]:
    """Fetch complete table-to-table and notebook-to-table lineage graph."""
    # 1. Table to Table Lineage
    query_t2t = f"""
    SELECT DISTINCT
        source_table_full_name,
        target_table_full_name
    FROM system.access.table_lineage
    WHERE source_table_full_name IS NOT NULL 
      AND target_table_full_name IS NOT NULL
    """
    if start_iso: query_t2t += f" AND event_time >= '{start_iso}'"
    if end_iso: query_t2t += f" AND event_time <= '{end_iso}'"

    # 2. Notebook to Table Lineage (Join with Audit to get Path)
    query_n2t = f"""
    SELECT DISTINCT
        COALESCE(audit.request_params['notebookPath'], 'InferredNotebook') as source,
        target_table_full_name as target
    FROM system.access.table_lineage lineage
    LEFT JOIN system.access.audit audit ON lineage.entity_run_id = audit.request_params['runId']
    WHERE lineage.entity_type = 'NOTEBOOK'
      AND target_table_full_name IS NOT NULL
    """
    if start_iso: query_n2t += f" AND lineage.event_time >= '{start_iso}'"
    if end_iso: query_n2t += f" AND lineage.event_time <= '{end_iso}'"

    full_query = f"""
    ({query_t2t})
    UNION ALL
    ({query_n2t})
    """
    
    rows = _execute_sql(full_query)
    results = []
    for row in rows:
        results.append({
            "source": row[0],
            "target": row[1]
        })
    return results
