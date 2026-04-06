import sqlite3
import hashlib
import json
import logging
from abc import ABC, abstractmethod
from datetime import datetime, timezone
from typing import List, Dict, Any

# Configure Logging
logger = logging.getLogger("PersistenceLayer")

class PersistenceProvider(ABC):
    @abstractmethod
    def save_facts(self, facts: List[Dict[str, Any]]):
        pass

    @abstractmethod
    def save_metrics(self, metrics: Dict[str, Any]):
        pass

    @abstractmethod
    def save_table_health(self, health_records: List[Dict[str, Any]]):
        pass

class SQLitePersistence(PersistenceProvider):
    """
    SQLite is used for demo portability.
    In production, this layer can be replaced with Unity Catalog or Azure SQL.
    """
    def __init__(self, db_path: str = "lineage.db"):
        self.db_path = db_path
        self._init_db()

    def _init_db(self):
        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()
        
        # Lineage Facts Table
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS lineage_fact (
                fact_id TEXT PRIMARY KEY,
                event_time TEXT,
                source_type TEXT,
                source_name TEXT,
                target_type TEXT,
                target_name TEXT,
                operation TEXT,
                pipeline_run_id TEXT,
                job_run_id TEXT,
                trigger_type TEXT,
                status TEXT,
                created_at TEXT
            )
        ''')

        # Discovery Metrics Table
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS discovery_metrics (
                run_id TEXT PRIMARY KEY,
                jobs_processed INTEGER,
                tasks_processed INTEGER,
                writes_detected INTEGER,
                facts_emitted INTEGER,
                unresolved_intent_count INTEGER,
                unresolved_write_count INTEGER,
                created_at TEXT
            )
        ''')

        # Table Health Registry
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS table_health (
                table_name TEXT PRIMARY KEY,
                last_successful_write TEXT,
                last_attempt_time TEXT,
                last_status TEXT,
                freshness_minutes INTEGER,
                slo_minutes INTEGER,
                freshness_status TEXT,
                upstream_job_run_id TEXT,
                evaluation_time TEXT
            )
        ''')
        
        # Add write_status column if it doesn't exist (Migration)
        try:
            cursor.execute("ALTER TABLE lineage_fact ADD COLUMN write_status TEXT")
        except sqlite3.OperationalError:
            pass # column already exists
        
        conn.commit()
        conn.close()

    def save_facts(self, facts: List[Dict[str, Any]], batch_size: int = 50):
        attempted = len(facts)
        inserted = 0
        skipped = 0
        errors = 0

        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()

        for i in range(0, attempted, batch_size):
            batch = facts[i : i + batch_size]
            try:
                # Prepare data for batch insert
                rows = []
                for f in batch:
                    # Deterministic Fact ID: SHA256(source_name + target_name + operation + event_time)
                    key = f"{f.get('source_name')}{f.get('target_name')}{f.get('operation')}{f.get('event_time')}"
                    fact_id = hashlib.sha256(key.encode()).hexdigest()
                    
                    rows.append((
                        fact_id,
                        f.get('event_time'),
                        f.get('source_type'),
                        f.get('source_name'),
                        f.get('target_type'),
                        f.get('target_name'),
                        f.get('operation'),
                        f.get('pipeline_run_id'),
                        f.get('job_run_id'),
                        f.get('trigger_type'),
                        f.get('status'),
                        f.get('write_status'),
                        datetime.now(timezone.utc).isoformat()
                    ))

                # INSERT OR IGNORE for idempotency
                cursor.executemany('''
                    INSERT OR IGNORE INTO lineage_fact (
                        fact_id, event_time, source_type, source_name,
                        target_type, target_name, operation, pipeline_run_id,
                        job_run_id, trigger_type, status, write_status, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ''', rows)
                
                inserted += cursor.rowcount
                skipped += (len(batch) - cursor.rowcount)
                
            except Exception as e:
                logger.error(f"[DB] Batch {i//batch_size + 1} failed: {e}")
                errors += len(batch)

        conn.commit()
        conn.close()

        # Discovery Report
        print("\n--- Persistence Summary ---")
        print(f"Facts Attempted:   {attempted}")
        print(f"Facts Inserted:    {inserted}")
        print(f"Duplicates Skipped: {skipped}")
        print(f"Errors:            {errors}")

    def save_metrics(self, metrics: Dict[str, Any]):
        try:
            conn = sqlite3.connect(self.db_path)
            cursor = conn.cursor()
            
            run_id = f"run_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}"
            
            cursor.execute('''
                INSERT INTO discovery_metrics (
                    run_id, jobs_processed, tasks_processed, writes_detected,
                    facts_emitted, unresolved_intent_count, unresolved_write_count, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            ''', (
                run_id,
                metrics.get('jobs_processed', 0),
                metrics.get('tasks_processed', 0),
                metrics.get('writes_detected', 0),
                metrics.get('lineage_facts_emitted', 0),
                metrics.get('unresolved_intent_count', 0),
                metrics.get('unresolved_write_count', 0),
                datetime.now(timezone.utc).isoformat()
            ))
            
            conn.commit()
            conn.close()
        except Exception as e:
            logger.error(f"[DB] Metrics save failed: {e}")

    def save_table_health(self, health_records: List[Dict[str, Any]]):
        try:
            conn = sqlite3.connect(self.db_path)
            cursor = conn.cursor()
            
            rows = []
            for r in health_records:
                rows.append((
                    r['table_name'],
                    r['last_successful_write'],
                    r['last_attempt_time'],
                    r['last_status'],
                    r['freshness_minutes'],
                    r['slo_minutes'],
                    r['freshness_status'],
                    r['upstream_job_run_id'],
                    r['evaluation_time']
                ))
            
            cursor.executemany('''
                INSERT OR REPLACE INTO table_health (
                    table_name, last_successful_write, last_attempt_time,
                    last_status, freshness_minutes, slo_minutes,
                    freshness_status, upstream_job_run_id, evaluation_time
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ''', rows)
            
            conn.commit()
            conn.close()
            logger.info(f"[DB] Saved health for {len(health_records)} tables.")
        except Exception as e:
            logger.error(f"[DB] Table health save failed: {e}")
