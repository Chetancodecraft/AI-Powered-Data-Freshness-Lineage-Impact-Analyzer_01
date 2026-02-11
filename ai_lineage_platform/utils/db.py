import sqlite3
import json
import os
from datetime import datetime, timezone

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DB_PATH = os.path.join(PROJECT_ROOT, "sla_db.db")

def init_db():
    """Initializes the SQLite database with the adf_metadata table."""
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    
    # ADF Metadata Table for Databricks Activities
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS adf_metadata (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            pipeline_name TEXT,
            pipeline_run_id TEXT,
            activity_name TEXT,
            activity_run_id TEXT,
            activity_type TEXT,
            databricks_notebook_or_job TEXT,
            linked_service_name TEXT,
            has_input_payload BOOLEAN DEFAULT 0,
            has_output_payload BOOLEAN DEFAULT 0,
            status TEXT,
            start_time TEXT,
            end_time TEXT,
            output_datasets TEXT,
            error_message TEXT,
            created_at TEXT
        )
    ''')
    
    # Unique index for deterministic upserts
    cursor.execute('''
        CREATE UNIQUE INDEX IF NOT EXISTS idx_pipeline_activity_run 
        ON adf_metadata (pipeline_run_id, activity_run_id)
    ''')
    
    conn.commit()
    conn.close()

def upsert_adf_metadata(metadata):
    """
    Upserts an ADF activity run record into the adf_metadata table.
    """
    try:
        conn = sqlite3.connect(DB_PATH)
        cursor = conn.cursor()
        
        cursor.execute('''
            INSERT INTO adf_metadata (
                pipeline_name, pipeline_run_id, activity_name, activity_run_id,
                activity_type, databricks_notebook_or_job, linked_service_name,
                has_input_payload, has_output_payload, status, start_time,
                end_time, output_datasets, error_message, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(pipeline_run_id, activity_run_id) DO UPDATE SET
                status = excluded.status,
                end_time = excluded.end_time,
                output_datasets = excluded.output_datasets,
                error_message = excluded.error_message,
                linked_service_name = excluded.linked_service_name,
                has_input_payload = excluded.has_input_payload,
                has_output_payload = excluded.has_output_payload,
                created_at = excluded.created_at
        ''', (
            metadata.get("pipeline_name"),
            metadata.get("pipeline_run_id"),
            metadata.get("activity_name"),
            metadata.get("activity_run_id"),
            metadata.get("activity_type"),
            metadata.get("databricks_notebook_or_job"),
            metadata.get("linked_service_name"),
            1 if metadata.get("input") else 0,
            1 if metadata.get("output") else 0,
            metadata.get("status"),
            metadata.get("start_time"),
            metadata.get("end_time"),
            json.dumps(metadata.get("output")),
            metadata.get("error_message"),
            datetime.now(timezone.utc).isoformat()
        ))
        conn.commit()
        conn.close()
    except Exception as e:
        print(f"[DB] Error upserting ADF metadata: {e}")
