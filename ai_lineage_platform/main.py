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
from ingestion.databricks_jobs import get_run_state
from core.ai_classifier import classify_error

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
        latest_write_per_table = {}

        for w in recent_writes:
            w_time = parse_iso_time(w['event_time'])
            tbl = w['table']
            writes_by_run[w['run_id']].append({'table': tbl, 'time': w_time})
            all_discovered_tables.add(tbl)
            if tbl not in latest_write_per_table or (w_time and w_time > latest_write_per_table[tbl]):
                latest_write_per_table[tbl] = w_time

        if all_discovered_tables:
            print(f"[Discovery] Phase B - Fetching historical writes for {len(all_discovered_tables)} tables...")
            hist_writes = fetch_latest_table_writes(list(all_discovered_tables))
            for hw in hist_writes:
                hw_time = parse_iso_time(hw['last_write'])
                tbl = hw['table']
                writes_by_run[hw['run_id']].append({'table': tbl, 'time': hw_time})
                if tbl not in latest_write_per_table or (hw_time and hw_time > latest_write_per_table[tbl]):
                    latest_write_per_table[tbl] = hw_time

        # Table Health Registry (Table -> Metadata)
        table_health_registry = defaultdict(lambda: {
            'last_write': None, 
            'latest_job_run': 'N/A', 
            'job_status': 'Unknown',
            'pipeline': 'MANUAL',
            'activity': 'ManualExecution',
            'trigger': 'Manual',
            'is_at_risk': False,
            'is_suspicious': False,
            'reason_modifiers': []
        })
        
        for tbl in all_discovered_tables:
            table_health_registry[tbl]['last_write'] = latest_write_per_table.get(tbl)

        # Track failure status per pipeline run (Requirement 5)
        pipeline_run_failures = {} # run_id -> bool (True if any activity failed)
        
        # AI-RCA: Track Unique Failures for Classification
        failures_to_classify = [] # List of dicts: {error, context, job_run_id}
        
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

        # ---------------------------------------------------------
        # Pre-computation: Build Expected Outputs Map (Metric Learning)
        # ---------------------------------------------------------
        # Map: (pipeline, activity) -> set(tables)
        # Map: (notebook_path) -> set(tables)
        expected_outputs = defaultdict(set)
        notebook_outputs = defaultdict(set)

        # 1. Learn from ADF Runs
        if not adf_df.empty:
            for _, row in adf_df.iterrows():
                if row['activity_status'] == 'Succeeded':
                    jid_raw = row['job_run_id']
                    if pd.notna(jid_raw):
                        jid = str(int(float(jid_raw))) if str(jid_raw).replace('.0','').isdigit() else str(jid_raw)
                        tables = [x['table'] for x in writes_by_run.get(jid, [])]
                        if tables:
                            key = (row['pipeline_name'], row['activity_name'])
                            expected_outputs[key].update(tables)
                            
                            # Also learn notebook -> tables if available
                            if row.get('notebook_path'):
                                notebook_outputs[row['notebook_path']].update(tables)

        # 2. Learn from Manual Runs (Audit)
        for jid, meta in job_metadata.items():
             tables = [x['table'] for x in writes_by_run.get(jid, [])]
             if tables:
                 # Find notebook for this job
                 # Simple heuristic: take first task's notebook
                 tasks = job_to_tasks.get(jid, [])
                 for tid in tasks:
                     nb = task_info.get(tid, {}).get('notebook')
                     if nb:
                         notebook_outputs[nb].update(tables)

        # AI-RCA: Track Unique Failures/Suspicious items for Classification
        # List of dicts: {error, context, job_run_id, status_type}
        analysis_queue = [] 
        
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
        
        # Lineage Tracking (for Deduplication)
        seen_lineage = set() # (jid, table, task_id)
        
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
                    
                    # -------------------------------------------------
                    # 1. AT_RISK Detection (Explicit Failure)
                    # -------------------------------------------------
                    if latest_act['activity_status'] in ['Failed', 'TimedOut', 'Canceled']:
                        err_msg = latest_act.get('error_message') or "Unknown failure (Status: {})".format(latest_act['activity_status'])
                        analysis_queue.append({
                            'error': err_msg,
                            'job_run_id': latest_act.get('job_run_id', 'N/A'),
                            'pipeline': p_name,
                            'activity': act_name,
                            'notebook_path': latest_act.get('notebook_path'),
                            'context_type': 'ADF_Activity',
                            'status_type': 'AT_RISK'
                        })
                    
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
                            
                            # -------------------------------------------------
                            # 2. SUSPICIOUS Detection (Silent Success) for Notebooks
                            # -------------------------------------------------
                            if not tables and latest_act['activity_status'] == 'Succeeded':
                                expected = expected_outputs.get((p_name, act_name)) or notebook_outputs.get(path)
                                if expected:
                                    print(f"         └── Notebook: {path}")
                                    print(f"               └── ⚠ Activity executed but wrote no tables (Expected: {len(expected)})")
                                    
                                    # Add to Analysis Queue with Synthetic Error
                                    analysis_queue.append({
                                        'error': f"Job succeeded but produced ZERO output rows. Expected tables {list(expected)} not written.",
                                        'job_run_id': jid,
                                        'pipeline': p_name,
                                        'activity': act_name,
                                        'notebook_path': path,
                                        'context_type': 'ADF_Activity',
                                        'status_type': 'SUSPICIOUS'
                                    })
                                    
                                    # Mark Registry
                                    for t in expected:
                                        reg = table_health_registry[t]
                                        reg['latest_job_run'] = jid
                                        reg['is_suspicious'] = True
                                        reg['job_status'] = 'Succeeded'
                                        reg['pipeline'] = p_name
                                        reg['activity'] = act_name
                                else:
                                     print(f"         └── Notebook: {path}")
                                     print(f"               └── Task executed but wrote no tables")

                            elif tables:
                                print(f"         └── Notebook: {path}")
                                if tables:
                                    for t in sorted(tables):
                                        # Deduplication (Requirement 11)
                                        lineage_key = (jid, t, None)
                                        if lineage_key in seen_lineage: continue
                                        seen_lineage.add(lineage_key)
                                        
                                        print(f"               ├── {t}")
                                        
                                        # Update Health Registry
                                        reg = table_health_registry[t]
                                        
                                        # Propagate Failure
                                        p_run_id = latest_act.get('pipeline_run_id')
                                        upstream_failed = pipeline_run_failures.get(p_run_id, False)
                                        current_failed = latest_act['activity_status'] == 'Failed'
                                        if current_failed: pipeline_run_failures[p_run_id] = True
                                        
                                        is_at_risk = upstream_failed or current_failed
                                        
                                        if not reg['is_at_risk'] or is_at_risk:
                                            reg.update({
                                                'latest_job_run': jid,
                                                'job_status': latest_act['activity_status'],
                                                'pipeline': p_name,
                                                'activity': act_name,
                                                'trigger': trigger,
                                                'is_at_risk': is_at_risk
                                            })
                                            if upstream_failed and not current_failed:
                                                reg['reason_modifiers'].append("Partial write due to upstream failure")
                                else:
                                    print(f"               └── ⚠ Activity executed but wrote no tables")
                        else:
                            tasks = job_to_tasks.get(jid, [])
                            all_job_tables = []
                            for tid in tasks:
                                t_tables = get_tables_for_task(tid, jid)
                                all_job_tables.extend(t_tables)
                            
                            # -------------------------------------------------
                            # 2b. SUSPICIOUS Detection (Silent Success) for Jobs
                            # -------------------------------------------------
                            if not all_job_tables and latest_act['activity_status'] == 'Succeeded':
                                expected = expected_outputs.get((p_name, act_name))
                                if expected:
                                    print(f"         └── ⚠ Job Run {jid} executed but wrote no tables (Expected: {len(expected)})")
                                     # Add to Analysis Queue
                                    analysis_queue.append({
                                        'error': f"Job succeeded but produced ZERO output rows. Expected tables {list(expected)} not written.",
                                        'job_run_id': jid,
                                        'pipeline': p_name,
                                        'activity': act_name,
                                        'notebook_path': 'Multiple',
                                        'context_type': 'ADF_Activity',
                                        'status_type': 'SUSPICIOUS'
                                    })
                                    # Mark Registry
                                    for t in expected:
                                        reg = table_health_registry[t]
                                        reg['latest_job_run'] = jid
                                        reg['is_suspicious'] = True
                                        reg['job_status'] = 'Succeeded'
                                        reg['pipeline'] = p_name
                                        reg['activity'] = act_name
                                else:
                                    print(f"         └── ⚠ Job Run {jid} executed but wrote no tables")

                            elif not all_job_tables:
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
                                            # Deduplication (Requirement 11)
                                            lineage_key = (jid, t, tid)
                                            if lineage_key in seen_lineage: continue
                                            seen_lineage.add(lineage_key)
                                            
                                            prefix = "                          " if nb else "                    "
                                            print(f"{prefix}├── {t}")
                                            
                                            # Update Health Registry
                                            reg = table_health_registry[t]
                                            
                                            # Propagate Failure
                                            p_run_id = latest_act.get('pipeline_run_id')
                                            upstream_failed = pipeline_run_failures.get(p_run_id, False)
                                            current_failed = latest_act['activity_status'] == 'Failed'
                                            if current_failed: pipeline_run_failures[p_run_id] = True
                                            
                                            is_at_risk = upstream_failed or current_failed
                                            
                                            if not reg['is_at_risk'] or is_at_risk:
                                                reg.update({
                                                    'latest_job_run': jid,
                                                    'job_status': latest_act['activity_status'],
                                                    'pipeline': p_name,
                                                    'activity': act_name,
                                                    'trigger': trigger,
                                                    'is_at_risk': is_at_risk
                                                })
                                                if upstream_failed and not current_failed:
                                                    reg['reason_modifiers'].append("Partial write due to upstream failure")
                                    else:
                                        prefix = "                          " if nb else "                    "
                                        marker = "⚠ " if "Databricks" in str(latest_act.get('activity_type', '')) else ""
                                        print(f"{prefix}└── {marker}Task executed but wrote no tables")
                                        
                print("")

        # Step 5: Handle Manual Executions
        remaining_jobs = set(job_metadata.keys()) - matched_job_runs
        if remaining_jobs:
            print("================================================================================")
            print("Manual Databricks Executions")
            print("================================================================================\n")
            for jid in sorted(remaining_jobs, reverse=True):
                meta = job_metadata[jid]
                
                # Check for runFailed in audit (Manual Run Failure)
                # Since we reverted SQL error extraction, we use API call here
                has_failure = any(r['action'] == 'runFailed' for r in db_audit if str(r['job_run_id']) == str(jid))
                nb_path = next((r['notebook_path'] for r in db_audit if str(r['job_run_id']) == str(jid) and r.get('notebook_path')), None)

                if has_failure:
                    print(f"   [!] Fetching error details for failed manual run {jid}...")
                    run_state = get_run_state(jid)
                    err_msg = run_state.get('state_message')
                    if err_msg:
                         analysis_queue.append({
                            'error': err_msg,
                            'job_run_id': jid,
                            'pipeline': 'MANUAL',
                            'activity': 'ManualRun',
                            'notebook_path': nb_path,
                            'context_type': 'Manual_Run',
                            'status_type': 'AT_RISK'
                        })

                r_time = parse_iso_time(meta['time'])
                
                tasks = job_to_tasks.get(jid, [])
                all_job_tables = []
                for tid in tasks:
                    all_job_tables.extend(get_tables_for_task(tid, jid))
                
                if not all_job_tables:
                    expected = notebook_outputs.get(nb_path) if nb_path else None
                    if expected and not has_failure:
                         print(f"   └── ⚠ Job Run {jid} executed but wrote no tables (Expected: {len(expected)})")
                         analysis_queue.append({
                            'error': f"Manual Job succeeded but produced ZERO output rows. Expected tables {list(expected)} not written.",
                            'job_run_id': jid,
                            'pipeline': 'MANUAL',
                            'activity': 'ManualRun',
                            'notebook_path': nb_path,
                            'context_type': 'Manual_Run',
                            'status_type': 'SUSPICIOUS'
                        })
                         # Mark Registry
                         for t in expected:
                            reg = table_health_registry[t]
                            # Only update if no better run found
                            if reg['latest_job_run'] == 'N/A' or (isinstance(reg['latest_job_run'], str) and reg['latest_job_run'].isdigit() and isinstance(jid, str) and jid.isdigit() and int(reg['latest_job_run']) < int(jid)): # Comparing strings is risky but jid is numeric-ish
                                reg['latest_job_run'] = jid
                                reg['is_suspicious'] = True
                                reg['job_status'] = 'Succeeded'
                                reg['pipeline'] = 'MANUAL'
                                reg['activity'] = 'ManualRun'
                    else:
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
                                # Deduplication
                                lineage_key = (jid, t, tid)
                                if lineage_key in seen_lineage: continue
                                seen_lineage.add(lineage_key)
                                
                                prefix = "                    " if nb else "              "
                                print(f"{prefix}├── {t}")
                                # Update Health Registry for Manual Runs
                                reg = table_health_registry[t]
                                # Only update if registry is empty for this table (don't overwrite ADF status)
                                if reg['latest_job_run'] == 'N/A':
                                    reg.update({
                                        'latest_job_run': jid,
                                        'job_status': 'Succeeded',
                                        'pipeline': 'MANUAL',
                                        'activity': 'ManualRun',
                                        'trigger': 'Manual'
                                    })
                        else:
                            prefix = "                    " if nb else "              "
                            print(f"{prefix}└── ⚠ Task executed but wrote no tables")

        # ==========================================
        # AI-RCA: Process Accumulated Analysis Queue
        # ==========================================
        rca_results = {} # job_run_id -> {bucket, summary}
        
        if analysis_queue:
            print(f"[AI-RCA] Processing {len(analysis_queue)} items for analysis...")
            
            # Deduplicate by Error Message + Context to save API calls
            # cache key: job_run_id (assuming one main failure per job run for simplicity)
            unique_failures = {}
            for f in analysis_queue:
                key = f.get('job_run_id')
                if key and key not in unique_failures:
                    unique_failures[key] = f
            
            current = 0
            total = len(unique_failures)
            for jid, fail_ctx in unique_failures.items():
                current += 1
                err_msg = fail_ctx['error']
                if not err_msg: continue
                
                # Check Cache (Local in-memory for this script run)
                if jid in rca_results:
                    continue
                    
                print(f"[AI-RCA] ({current}/{total}) Analyzing Job {jid} ({fail_ctx['status_type']})...")
                try:
                    classification = classify_error(err_msg, fail_ctx)
                    rca_results[jid] = {
                        'bucket': classification.get('bucket', 'Unknown'),
                        'summary': classification.get('summary', 'No summary available.')
                    }
                except Exception as e:
                    print(f"   [!] AI Call Failed: {e}")
                    rca_results[jid] = {'bucket': 'AI_ERROR', 'summary': str(e)}

        # Step 6: Unified Table Health Report
        print("\n" + "="*80)
        print("UNIFIED TABLE HEALTH & RCA REPORT (SLO: 60 Minutes)")
        print("="*80)
        
        SLO_MINUTES = 60
        
        for tbl in sorted([k for k in table_health_registry.keys() if k]):
            reg = table_health_registry[tbl]
            last_write = reg['last_write']
            
            latency = 0
            if last_write:
                latency = int((now - last_write).total_seconds() / 60)
            
            # Classification Logic
            status = "HEALTHY"
            reason = "Table is up-to-date and upstream runs succeeded."
            
            if reg['is_at_risk']:
                status = "AT_RISK"
                reason = f"Upstream failure detected in activity '{reg['activity']}'."
                if reg['reason_modifiers']: reason += f" ({', '.join(reg['reason_modifiers'])})"
            elif reg['is_suspicious']:
                status = "SUSPICIOUS"
                reason = "Latest job indicates success, but no write was recorded to this table."
            elif latency > SLO_MINUTES:
                status = "STALE"
                reason = f"Latency ({latency}m) exceeds SLO ({SLO_MINUTES}m)."
            elif not last_write:
                status = "STALE"
                reason = "No write history found within the discovery window (Metadata Gap)."
                
            status_marker = "⚠ " if status != "HEALTHY" else "✔ "
            
            # Print Unified Block
            print(f"TABLE: {status_marker}{tbl}")
            print("-" * 40)
            print(f"  Latest Job Run  : {reg['latest_job_run']}")
            print(f"  Pipeline/Activity: {reg['pipeline']} / {reg['activity']}")
            print(f"  Trigger         : {reg['trigger']}")
            print(f"  Last Write      : {last_write.isoformat() if last_write else 'N/A'}")
            print(f"  Latency         : {latency} min (SLO: {SLO_MINUTES})")
            print(f"  Status          : {status}")
            
            if status in ['AT_RISK', 'SUSPICIOUS']:
                 rca = rca_results.get(reg['latest_job_run'])
                 if rca:
                     print(f"  Failure Bucket  : {rca.get('bucket')}")
                     print(f"  RCA Summary     : {rca.get('summary')}")
            
            print(f"  Reason          : {reason}")
            print("=" * 80)

        print("\n--- Discovery Cycle Complete ---\n")

    except Exception as e:
        import traceback
        print(f"\n[CRITICAL FAILURE] {e}")
        traceback.print_exc()

if __name__ == "__main__":
    main()
