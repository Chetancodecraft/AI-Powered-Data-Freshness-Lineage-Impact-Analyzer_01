import pandas as pd
from datetime import datetime, timedelta, timezone
from tabulate import tabulate

def _format_duration(start_iso: str, end_iso: str) -> str:
    """Calculates duration between two ISO UTC strings and returns human-readable format."""
    try:
        if start_iso == "N/A" or end_iso == "N/A":
            return "N/A"
        
        start = datetime.fromisoformat(start_iso.replace('Z', '+00:00'))
        end = datetime.fromisoformat(end_iso.replace('Z', '+00:00'))
        
        diff = end - start
        seconds = int(diff.total_seconds())
        if seconds < 0: return "0s"
        
        mins, secs = divmod(seconds, 60)
        if mins > 0:
            return f"{mins}m {secs}s"
        return f"{secs}s"
    except:
        return "N/A"

def correlate_adf_databricks(adf_df: pd.DataFrame, db_df: pd.DataFrame, intent_map: dict = None, buffer_mins: int = 10):
    """
    Correlates ADF activity facts with Databricks run facts, enriched with design-time intent.
    
    Args:
        adf_df: DataFrame of ADF activity lineage facts
        db_df: DataFrame of Databricks run/task facts
        intent_map: dict mapping pipeline names to activity intents
        buffer_mins: Minutes to buffer the ADF window for matching
    """
    if adf_df.empty:
        print("[Correlator] No ADF facts to correlate.")
        return

    # Ensure time columns are datetime objects for comparison
    adf_df = adf_df.copy()
    adf_df['start_dt'] = pd.to_datetime(adf_df['start_time'], utc=True)
    adf_df['end_dt'] = pd.to_datetime(adf_df['end_time'], utc=True)
    
    if not db_df.empty:
        db_df = db_df.copy()
        db_df['start_dt'] = pd.to_datetime(db_df['run_start_time'], utc=True)

    # Group by Pipeline Run for reporting
    grouped = adf_df.groupby(['pipeline_name', 'pipeline_run_id'])
    
    all_pipeline_results = []
    
    for (pipe_name, run_id), pipe_group in grouped:
        p_start = pipe_group['start_dt'].min()
        p_end = pipe_group['end_dt'].max()
        
        # Get intent for this pipeline
        pipe_intent = (intent_map or {}).get(pipe_name, {})
        
        print("\n" + "="*110)
        print(f"ADF PIPELINE: {pipe_name}")
        print(f"PipelineRunId: {run_id}")
        print(f"Window: {p_start.strftime('%H:%M:%S')} → {p_end.strftime('%H:%M:%S')} UTC")
        print("="*110)
        
        results = []
        
        for _, adf_row in pipe_group.iterrows():
            act_name = adf_row['activity_name']
            adf_start = adf_row['start_dt']
            adf_end = adf_row['end_dt']
            
            # Get design-time intent
            intent = pipe_intent.get(act_name, {})
            expected_engine = intent.get("expected_engine", "ADF")
            expected_notebook = intent.get("expected_notebook", "NA")

            # 1. Matching Logic
            matches = pd.DataFrame()
            if expected_engine == "Databricks" and not db_df.empty:
                # Priority: Match by Notebook Path + Time Buffer
                matches = db_df[
                    (db_df['notebook_path'] == expected_notebook) &
                    (db_df['start_dt'] >= adf_start - timedelta(minutes=buffer_mins)) &
                    (db_df['start_dt'] <= adf_end + timedelta(minutes=buffer_mins))
                ]
                
                # Fallback: Match by Time Buffer only (if path doesn't match or is NA)
                if matches.empty:
                    matches = db_df[
                        (db_df['start_dt'] >= adf_start - timedelta(minutes=buffer_mins)) &
                        (db_df['start_dt'] <= adf_end + timedelta(minutes=buffer_mins))
                    ]
            
            if matches.empty:
                # Scenario: Design-time intent exists but no runtime execution found
                db_status = "NOT_TRIGGERED" if expected_engine == "Databricks" else "NA"
                row_data = {
                    "pipeline_name": pipe_name,
                    "pipeline_run_id": run_id,
                    "ADF Activity": act_name,
                    "ADF Status": adf_row['execution_status'],
                    "Expected Engine": expected_engine,
                    "Notebook (Design)": expected_notebook,
                    "DB Run ID": "NA",
                    "DB Job": "NA",
                    "DB Status": db_status,
                    "Duration": _format_duration(adf_row['start_time'], adf_row['end_time']),
                    "error_message": adf_row['error_message']
                }
                results.append(row_data)
                all_pipeline_results.append(row_data)
            else:
                # Scenario: One or more matching Databricks runs found
                for _, db_row in matches.iterrows():
                    row_data = {
                        "pipeline_name": pipe_name,
                        "pipeline_run_id": run_id,
                        "ADF Activity": act_name,
                        "ADF Status": adf_row['execution_status'],
                        "Expected Engine": expected_engine,
                        "Notebook (Design)": expected_notebook,
                        "DB Run ID": str(db_row['run_id']),
                        "DB Job": str(db_row.get('job_id', 'NA')),
                        "DB Status": db_row['run_status'],
                        "Duration": _format_duration(db_row['run_start_time'], db_row['run_end_time']),
                        "error_message": db_row['error_message'] or adf_row['error_message']
                    }
                    results.append(row_data)
                    all_pipeline_results.append(row_data)
        
        # Display Result Table using grid format for maximum clarity
        if results:
            print(tabulate(results, headers="keys", tablefmt="grid"))
        else:
            print("No activities found for this pipeline.")

    print("\n[Correlator] Cross-platform execution correlation complete.")
    return all_pipeline_results
