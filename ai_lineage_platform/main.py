# Pure Lineage Discovery Engine
# Objective: Deterministic Lineage ADF -> Databricks -> Unity Catalog Tables
# (Removed all SLA, RCA, Risk logic)

import os
import sys
import pandas as pd
from datetime import datetime, timedelta, timezone
from collections import defaultdict

# Add project root to path
sys.path.append(os.path.dirname(os.path.abspath(__file__)))

from config.settings import ADF_CONFIG, DATABRICKS_CONFIG
from ingestion.adf import fetch_adf_pipeline_activity_runs
from ingestion.databricks_uc import fetch_audit_job_runs, fetch_table_writes, fetch_latest_table_writes

DISCOVERY_WINDOW_HOURS = 48

def parse_iso_time(ts):
    if not ts or pd.isna(ts): return None
    try:
        # standard ISO format handling
        return pd.to_datetime(ts).to_pydatetime()
    except:
        return None

def main():
    # 0. Define Dynamic Discovery Window
    now = datetime.now(timezone.utc)
    start_window = now - timedelta(hours=DISCOVERY_WINDOW_HOURS)
    
    print("\n" + "="*80)
    print("Dynamic Discovery Window")
    print(f"From : {start_window.isoformat()}")
    print(f"To   : {now.isoformat()}")
    print("="*80 + "\n")
    
    try:
        # Step 1: Fetch ADF Pipeline Runs (Primary Entry Point)
        print(f"[Discovery] Fetching ADF activities (last {DISCOVERY_WINDOW_HOURS}h)...")
        adf_df = fetch_adf_pipeline_activity_runs(ADF_CONFIG, start_iso=start_window.isoformat(), end_iso=now.isoformat())
        
        # Step 2: Query Databricks Audit (for execution graph)
        print(f"[Discovery] Querying Databricks Audit (last {DISCOVERY_WINDOW_HOURS}h)...")
        db_audit = fetch_audit_job_runs(start_iso=start_window.isoformat(), end_iso=now.isoformat())
        
        # Step 3: Query Databricks Table Writes
        print(f"[Discovery] Querying Databricks Table Writes (last {DISCOVERY_WINDOW_HOURS}h)...")
        recent_writes = fetch_table_writes(start_iso=start_window.isoformat(), end_iso=now.isoformat())
        
        # Index Execution Graph from Audit
        job_metadata = {} 
        task_windows = defaultdict(lambda: {'start': None, 'end': None}) 
        task_info = {} 
        job_to_tasks = defaultdict(list)
        
        for record in db_audit:
            jid = record.get('job_run_id') 
            rid = record.get('run_id')     
            action = record.get('action')
            if not jid: continue

            if jid not in job_metadata:
                job_metadata[jid] = {'time': record['event_time']}

            if jid != rid: # Task event
                if rid not in job_to_tasks[jid]:
                    job_to_tasks[jid].append(rid)
                
                t_time = parse_iso_time(record['event_time'])
                if action == 'runStart':
                    task_windows[rid]['start'] = t_time
                    task_info[rid] = {
                        'notebook': record['notebook_path'],
                        'task_key': record.get('task_key')
                    }
                elif action == 'runSucceeded':
                    task_windows[rid]['end'] = t_time

        # Index Table Writes by Run ID for O(1) initial lookup
        writes_by_run = defaultdict(list)
        all_discovered_tables = set()

        for w in recent_writes:
            w_time = parse_iso_time(w['event_time'])
            writes_by_run[w['run_id']].append({'table': w['table'], 'time': w_time})
            all_discovered_tables.add(w['table'])

        if all_discovered_tables:
            print(f"[Discovery] Phase B - Fetching historical writes for {len(all_discovered_tables)} tables...")
            hist_writes = fetch_latest_table_writes(list(all_discovered_tables))
            for hw in hist_writes:
                hw_time = parse_iso_time(hw['last_write'])
                writes_by_run[hw['run_id']].append({'table': hw['table'], 'time': hw_time})

        def get_tables_for_task(tid, jid):
            window = task_windows.get(tid, {})
            t_start = window.get('start')
            t_end = window.get('end')
            
            matched = set()
            # 1. Direct matches by tid
            for fact in writes_by_run.get(tid, []):
                matched.add(fact['table'])
            
            # 2. Temporal matches by jid
            if jid and jid != tid and t_start:
                upper_bound = t_end if t_end else t_start + timedelta(minutes=30)
                for fact in writes_by_run.get(jid, []):
                    if fact['time'] and t_start <= fact['time'] <= upper_bound:
                        matched.add(fact['table'])
            
            return sorted([t for t in matched if t])

        # Step 4: Map ADF -> Databricks and Print
        matched_job_runs = set()
        
        if not adf_df.empty:
            # Group by Pipeline + Trigger
            header_groups = adf_df.groupby(['pipeline_name', 'trigger_type'])
            
            for (p_name, trigger), p_group in header_groups:
                print(f"ADF Pipeline: {p_name}  (Trigger: {trigger})")
                
                # Further group by Activity Name to deduplicate repeated activities
                activity_groups = p_group.groupby('activity_name')
                for act_name, a_group in activity_groups:
                    # Get the most recent status for the activity in this group
                    latest_act = a_group.sort_values('pipeline_start', ascending=False).iloc[0]
                    status_str = f"({latest_act['activity_status']})"
                    
                    # Collect all job runs and sources associated with this activity
                    act_jids = []
                    all_sources = set()
                    for _, row in a_group.iterrows():
                        jid_raw = row['job_run_id']
                        if pd.notna(jid_raw):
                            jid = str(int(float(jid_raw))) if str(jid_raw).replace('.0','').isdigit() else str(jid_raw)
                            if jid not in act_jids: act_jids.append(jid)
                        
                        row_sources = row.get('sources', [])
                        if isinstance(row_sources, list):
                            for s in row_sources: all_sources.add(s)
                    
                    if not act_jids and "Databricks" in str(latest_act['activity_type']):
                        status_str = "(Failed / No job triggered)"
                    
                    print(f"   └── Activity: {act_name} {status_str}")
                    
                    # Print Discovered Sources
                    for src in sorted(list(all_sources)):
                        print(f"         └── Source: {src}")
                    
                    is_direct_notebook = str(latest_act.get('activity_type')) == "DatabricksNotebook"
                    
                    for jid in act_jids:
                        matched_job_runs.add(jid)
                        
                        if is_direct_notebook:
                            # Deduplication: only show latest execution for direct notebooks
                            latest_jid_raw = latest_act.get('job_run_id')
                            target_jid = str(int(float(latest_jid_raw))) if str(latest_jid_raw).replace('.0','').isdigit() else str(latest_jid_raw)
                            if jid != target_jid: continue
                            
                            path = latest_act.get('notebook_path') or "Unknown Path"
                            tables = list(set(writes_by_run.get(jid, [])))
                            if not tables:
                                print(f"         └── Notebook: {path}")
                                print(f"               └── Task executed but wrote no tables")
                            else:
                                print(f"         └── Notebook: {path}")
                                for t in sorted(tables):
                                    print(f"               ├── {t}")
                        else:
                            tasks = job_to_tasks.get(jid, [])
                            all_job_tables = []
                            for tid in tasks:
                                all_job_tables.extend(get_tables_for_task(tid, jid))
                            
                            if not all_job_tables:
                                print(f"         └── ⚠ Job Run {jid} executed but wrote no tables")
                            else:
                                print(f"         └── Databricks Job Run: {jid}")
                                for tid in sorted(tasks):
                                    t_meta = task_info.get(tid, {})
                                    nb = t_meta.get('notebook')
                                    tables = get_tables_for_task(tid, jid)
                                    
                                    label = f" (Upstream Activity: {act_name})"
                                    print(f"              └── Task: {t_meta.get('task_key', tid)}{label}")
                                    if nb:
                                        print(f"                    └── Notebook: {nb}")
                                    
                                    if tables:
                                        for t in tables:
                                            prefix = "                          " if nb else "                    "
                                            print(f"{prefix}├── {t}")
                                    else:
                                        prefix = "                          " if nb else "                    "
                                        print(f"{prefix}└── Task executed but wrote no tables")
                print("")

        # Step 5: Handle Manual Executions
        remaining_jobs = set(job_metadata.keys()) - matched_job_runs
        if remaining_jobs:
            print("================================================================================")
            print("Manual Databricks Executions")
            print("================================================================================\n")
            for jid in sorted(remaining_jobs, reverse=True):
                meta = job_metadata[jid]
                r_time = parse_iso_time(meta['time'])
                
                tasks = job_to_tasks.get(jid, [])
                all_job_tables = []
                for tid in tasks:
                    all_job_tables.extend(get_tables_for_task(tid, jid))
                
                if not all_job_tables:
                    print(f"   └── ⚠ Job Run {jid} executed but wrote no tables (Started: {r_time.isoformat() if r_time else 'N/A'})")
                else:
                    print(f"   └── Job Run: {jid} (Started: {r_time.isoformat() if r_time else 'N/A'})")
                    for tid in sorted(tasks):
                        t_meta = task_info.get(tid, {})
                        nb = t_meta.get('notebook')
                        tables = get_tables_for_task(tid, jid)
                        
                        print(f"        └── Task: {t_meta.get('task_key', tid)}")
                        if nb:
                            print(f"              └── Notebook: {nb}")
                        
                        if tables:
                            for t in tables:
                                prefix = "                    " if nb else "              "
                                print(f"{prefix}├── {t}")
                        else:
                            prefix = "                    " if nb else "              "
                            print(f"{prefix}└── Task executed but wrote no tables")

        print("\n--- Discovery Cycle Complete ---\n")

    except Exception as e:
        import traceback
        print(f"\n[CRITICAL FAILURE] {e}")
        traceback.print_exc()

if __name__ == "__main__":
    main()
