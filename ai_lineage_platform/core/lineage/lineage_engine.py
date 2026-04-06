import pandas as pd
from datetime import datetime, timezone, timedelta
import os
import json
import hashlib
import logging
from typing import List, Optional, Dict, Any, Set
from dataclasses import dataclass, asdict
from collections import defaultdict

# Ingestion Modules
from ingestion.adf import fetch_adf_pipeline_activity_runs
from ingestion.databricks_uc import (
    fetch_execution_graph, 
    fetch_table_writes, 
    fetch_lineage_graph, 
    fetch_existing_tables, 
    fetch_latest_table_writes
)
from core.lineage.normalization import normalize_run_id
from ingestion.databricks_jobs import fetch_databricks_jobs
from config.settings import ADF_CONFIG
from core.lineage.lineage_graph import build_edges, propagate_impact, print_graph, print_hierarchical_graph

# Configure Logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s [%(levelname)s] %(message)s')
logger = logging.getLogger("LineageEngineV2")

@dataclass
class LineageFact:
    fact_id: str
    event_time: str
    trigger_type: str
    pipeline_name: str
    activity_name: str
    source_table: Optional[str]
    target_table: Optional[str]
    status: str
    confidence: float
    created_at: str
    # metadata for tracking
    job_run_id: str
    task_run_id: str
    write_status: str
    algorithm_version: str = "v2_execution_first"

class LineageBuilder:
    def __init__(self, window_hours: int = 24, stability_window_minutes: int = 10, 
                 enable_debug_snapshot: bool = True, persistence_provider=None):
        self.window_hours = window_hours
        self.stability_window_minutes = stability_window_minutes
        self.enable_debug_snapshot = enable_debug_snapshot
        self.persistence_provider = persistence_provider
        
        self.adf_facts = pd.DataFrame() 
        self.exec_graph = []            
        self.data_facts = []            
        self.job_id_to_name = {}
        self.unified_lineage = []
        
        # Strict Observability Metrics
        self.metrics = {
            "jobs_processed": 0,
            "tasks_processed": 0,
            "writes_detected": 0,
            "lineage_facts_emitted": 0,
            "unresolved_intent_count": 0,
            "unresolved_write_count": 0,
            "total_edges": 0,
            "adf_to_dbx_edges": 0,
            "dbx_to_table_edges": 0,
            "impact_analysis_records": 0
        }

    def _get_stability_cut_off(self) -> datetime:
        return datetime.now(timezone.utc) - timedelta(minutes=self.stability_window_minutes)

    # -------------------------------------------------------------------------
    # INGESTION LAYER (PHASES A, B, C)
    # -------------------------------------------------------------------------

    def ingest_intent(self, start_iso: str, end_iso: str):
        """Phase A: Control Plane (ADF)"""
        try:
            self.adf_facts = fetch_adf_pipeline_activity_runs(ADF_CONFIG, start_iso, end_iso)
            logger.info(f"Ingested {len(self.adf_facts)} ADF Activities (Intent).")
            if self.enable_debug_snapshot:
                self.adf_facts.to_json("debug_phase_a_intent.json", orient="records")
        except Exception as e:
            logger.error(f"Phase A Ingestion Failed: {e}", exc_info=True)
            raise

    def ingest_execution(self, start_iso: str, end_iso: str):
        """Phase B: Execution Plane (Databricks)"""
        try:
            raw_exec = fetch_execution_graph(start_iso, end_iso)
            
            # Apply Stability Window
            cutoff = self._get_stability_cut_off()
            self.exec_graph = [e for e in raw_exec if pd.to_datetime(e['event_time'], utc=True) < cutoff]
            
            logger.info(f"Ingested {len(self.exec_graph)} execution events (Filtered by {self.stability_window_minutes}m stability window).")
            if self.enable_debug_snapshot:
                with open("debug_phase_b_execution.json", "w") as f:
                    json.dump(self.exec_graph, f, indent=2, default=str)
        except Exception as e:
            logger.error(f"Phase B Ingestion Failed: {e}", exc_info=True)
            raise

    def ingest_outcome(self, start_iso: str, end_iso: str):
        """Phase C: Data Plane (Unity Catalog Writes)"""
        try:
            self.data_facts = fetch_table_writes(start_iso, end_iso)
            logger.info(f"Ingested {len(self.data_facts)} Table Write events.")
            if self.enable_debug_snapshot:
                with open("debug_phase_c_outcome.json", "w") as f:
                    json.dump(self.data_facts, f, indent=2, default=str)
        except Exception as e:
            logger.error(f"Phase C Ingestion Failed: {e}", exc_info=True)
            raise

    def persist_debug_snapshots(self):
        """Requirement 10: Store raw JSON for debug analysis."""
        if not self.enable_debug_snapshot: return
        logger.info("[Persistence] Saving Debug Snapshots to local JSON...")
        
        try:
            timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
            debug_dir = "debug_snapshots"
            if not os.path.exists(debug_dir):
                os.makedirs(debug_dir)
            
            # Phase A Snapshot
            intent_path = os.path.join(debug_dir, f"intent_{timestamp}.json")
            self.adf_facts.to_json(intent_path, orient="records", indent=2)
            
            # Phase B Snapshot
            exec_path = os.path.join(debug_dir, f"execution_{timestamp}.json")
            with open(exec_path, "w") as f:
                json.dump(self.exec_graph, f, indent=2, default=str)
            
            # Phase C Snapshot
            outcome_path = os.path.join(debug_dir, f"outcome_{timestamp}.json")
            with open(outcome_path, "w") as f:
                json.dump(self.data_facts, f, indent=2, default=str)
                
            logger.info(f"[Persistence] Snapshots saved to {debug_dir}/")
            
        except Exception as e:
            logger.warning(f"[Persistence] Debug snapshot persistence failed: {e}")

    # -------------------------------------------------------------------------
    # PROCESSING LAYER
    # -------------------------------------------------------------------------

    def build_execution_tree(self) -> Dict[str, Dict]:
        """Reconstruct valid execution hierarchy from raw Phase B events."""
        run_map = defaultdict(lambda: {
            'events': [],
            'start_time': None,
            'end_time': None,
            'status': 'Unknown',
            'job_run_id': None,
            'parent_run_id': None,
            'adf_link': None,
            'notebook_path': 'Unknown'
        })

        for evt in self.exec_graph:
            rid = evt.get('task_run_id') or evt.get('job_run_id')
            if not rid: continue

            meta = run_map[rid]
            meta['events'].append(evt)
            meta['job_run_id'] = str(evt.get('job_run_id'))
            meta['parent_run_id'] = str(evt.get('parent_run_id')) if evt.get('parent_run_id') else None
            
            # Capture ADF Link from Audit Tags (Attempt 1)
            if evt.get('adf_run_id'):
                meta['adf_link'] = {
                    'pipeline': evt.get('adf_pipeline'),
                    'activity': evt.get('adf_activity'),
                    'run_id': str(evt.get('adf_run_id'))
                }

            if evt.get('notebook_path'):
                meta['notebook_path'] = evt['notebook_path']

            # Time & Status Logic (Idempotent for multiple events)
            ts = pd.to_datetime(evt['event_time'], utc=True)
            if evt['action'] == 'runStart':
                if not meta['start_time'] or ts < meta['start_time']:
                    meta['start_time'] = ts
            elif evt['action'] in ['runSucceeded', 'runFailed']:
                if not meta['end_time'] or ts > meta['end_time']:
                    meta['end_time'] = ts
                    meta['status'] = 'Succeeded' if evt['action'] == 'runSucceeded' else 'Failed'

        return run_map

    def resolve_final_task_status(self, run_map: Dict) -> Dict[str, str]:
        """Returns map of TaskID -> Final Status, ignoring intermediate failures if later succeeded."""
        # Note: Since we use Latest event_time in build_execution_tree, the status is already 'Final'
        return {rid: meta['status'] for rid, meta in run_map.items()}

    def link_intent(self, job_run_id: str, run_meta: Dict) -> Dict[str, str]:
        """Requirement 1 & 3: Maps Databricks Job to ADF Intent or Manual/Schedule."""
        job_run_id = normalize_run_id(job_run_id)
        
        # Attempt 1: From Audit Tag Snapshot
        if run_meta.get('adf_link'):
            return {
                "pipeline": run_meta['adf_link']['pipeline'],
                "activity": run_meta['adf_link']['activity'],
                "run_id": normalize_run_id(run_meta['adf_link']['run_id']),
                "trigger": "ADF_Tag_Link"
            }

        # Attempt 2: ADF Ingested Metadata Lookup
        if not self.adf_facts.empty:
            match = self.adf_facts[self.adf_facts['job_run_id'] == job_run_id]
            if not match.empty:
                row = match.iloc[0]
                return {
                    "pipeline": row['pipeline_name'],
                    "activity": row['activity_name'],
                    "run_id": normalize_run_id(row['pipeline_run_id']),
                    "trigger": row['trigger_type']
                }

        # Final Fallback: Manual/Schedule (Requirement 1)
        self.metrics["unresolved_intent_count"] += 1
        return {
            "pipeline": "Unknown",
            "activity": "AdHoc_or_Direct",
            "run_id": "N/A",
            "trigger": "Manual"
        }

    def link_writes(self, task_run_id: str, job_run_id: str, run_meta: Dict) -> List[Dict]:
        """Defensive Linking: Maps writes to execution tasks."""
        # 1. Exact Task Run ID Match
        writes = [w for w in self.data_facts if str(w['task_run_id']) == str(task_run_id)]
        
        # 2. Fallback: Proximity Matching for Job Run ID (Handling UC reporting Job ID instead of Task ID)
        if not writes:
            # Look for writes where either task_run_id matches job_run_id 
            # (since fetch_table_writes normalizes everything to task_run_id)
            potential_writes = [w for w in self.data_facts if str(w['task_run_id']) == str(job_run_id)]
            
            if potential_writes and run_meta['start_time'] and run_meta['end_time']:
                win_start = run_meta['start_time'] - timedelta(minutes=5) # 5m Grace
                win_end = run_meta['end_time'] + timedelta(minutes=5)
                for w in potential_writes:
                    w_time = pd.to_datetime(w['write_time'], utc=True)
                    if win_start <= w_time <= win_end:
                        writes.append(w)

        if not writes:
            # Case 3: write mapping fails explicitly
            self.metrics["unresolved_write_count"] += 1
            return []

        return writes

    def emit_lineage_fact(self, data: Dict) -> Dict:
        """Requirement 8: Standardizes fact emission for all phases."""
        return {
            "event_time": data.get('timestamp') or datetime.now(timezone.utc).isoformat(),
            "source_type": "Databricks_Notebook" if data.get('source_table') is None else "UC_Table",
            "source_name": data.get('source_table') or "notebook_execution",
            "target_type": "UC_Table",
            "target_name": data['target_table'],
            "operation": "WRITE",
            "pipeline_run_id": normalize_run_id(data.get('pipeline_run_id')),
            "job_run_id": normalize_run_id(data['job_run_id']),
            "trigger_type": data['trigger'],
            "status": data['status'],
            "write_status": data.get('write_status', 'NoWrite')
        }

    # -------------------------------------------------------------------------
    # ORCHESTRATION
    # -------------------------------------------------------------------------

    def run_discovery(self, start_iso: str, end_iso: str) -> Dict[str, Any]:
        """Deterministic Execution-First Lineage Discovery (v2) with Abstract Persistence."""
        logger.info(f"Starting Discovery (Execution-First v2) for {start_iso} to {end_iso}")
        
        # Phase 1: Ingest
        self.ingest_intent(start_iso, end_iso)
        self.ingest_execution(start_iso, end_iso)
        self.ingest_outcome(start_iso, end_iso)

        # Phase 1.5: Build Graph (Requirement 7)
        edges = build_edges(self.adf_facts, self.exec_graph, self.data_facts)
        
        # Debug Visualization (Requirement: Human-readable hierarchical print)
        print_hierarchical_graph(edges)
        
        # Update Metrics
        self.metrics["total_edges"] = len(edges)
        self.metrics["adf_to_dbx_edges"] = len([e for e in edges if e.edge_type == "ADF_TO_DBX"])
        self.metrics["dbx_to_table_edges"] = len([e for e in edges if e.edge_type == "DBX_TO_TABLE"])
        # Update unresolved write count from graph builder findings
        # (Though we already track it in ingest_outcome, graph builder adds stricter checks)

        # Phase 2: Structural Analysis
        run_map = self.build_execution_tree()
        
        # Phase 3: Traversal
        self.unified_lineage = []
        root_job_runs = {meta['job_run_id'] for meta in run_map.values() if meta['job_run_id']}
        self.metrics["jobs_processed"] = len(root_job_runs)

        for jid in sorted(list(root_job_runs)):
            jid = normalize_run_id(jid)
            job_meta = run_map.get(jid, {})
            # Requirement 4: Log final status
            print(f"[DBX] Job {jid} final status: {job_meta.get('status', 'Unknown')}")
            
            # 3.1 Link Intent (Requirement 1 & 3)
            intent = self.link_intent(jid, job_meta)
            
            # 3.2 Find all Tasks for this Job
            tasks = [rid for rid, m in run_map.items() if m['job_run_id'] == jid and rid != jid]
            self.metrics["tasks_processed"] += len(tasks)

            if not tasks:
                tasks = [jid]

            for tid in tasks:
                t_meta = run_map[tid]
                writes = self.link_writes(tid, jid, t_meta)
                
                # Metadata for Fact
                ts = t_meta['end_time'] or t_meta['start_time'] or datetime.now(timezone.utc)
                ts_str = ts.isoformat()
                
                # Determine Write Status (Orphan Detection)
                w_status = "Linked"
                if not writes:
                    w_status = "Failed" if t_meta['status'] == 'Failed' else "NoWrite"
                
                # Emit Facts
                if writes:
                    for w in writes:
                        self.metrics["writes_detected"] += 1
                        fact = self.emit_lineage_fact({
                            "pipeline_run_id": intent['run_id'],
                            "trigger": intent['trigger'],
                            "job_run_id": jid,
                            "task_run_id": tid,
                            "source_table": w.get('source_table'),
                            "target_table": w['table_name'],
                            "status": t_meta['status'],
                            "write_status": w_status,
                            "timestamp": ts_str
                        })
                        self.unified_lineage.append(fact)
                        self.metrics["lineage_facts_emitted"] += 1
                else:
                    # Capture Execution even with No Write
                    fact = self.emit_lineage_fact({
                        "pipeline_run_id": intent['run_id'],
                        "trigger": intent['trigger'],
                        "job_run_id": jid,
                        "task_run_id": tid,
                        "source_table": None,
                        "target_table": "None",
                        "status": t_meta['status'],
                        "write_status": w_status,
                        "timestamp": ts_str
                    })
                    self.unified_lineage.append(fact)
                    self.metrics["lineage_facts_emitted"] += 1

        # Phase 4: Impact Propagation (Failure Propagation Requirement)
        impact_map = {}
        for rid, meta in run_map.items():
            if meta['status'] == 'Failed':
                # Map to Node Name
                failed_node = f"DBX:{rid}"
                impacted = propagate_impact(edges, failed_node)
                if impacted:
                    impact_map[failed_node] = impacted
                    # Visual Impact Test (Requirement: console visibility)
                    print(f"[Impact Test] {failed_node} → {impacted}")

        self.metrics["impact_analysis_records"] = len(impact_map)
        
        # Save Impact Analysis to persistent storage if needed
        if impact_map:
            with open("impact_analysis.json", "w") as f:
                json.dump(impact_map, f, indent=2)

        # Persistence (MANDATORY Abstract Layer)
        if self.persistence_provider:
            self.persistence_provider.save_facts(self.unified_lineage)
            self.persistence_provider.save_metrics(self.metrics)

        # Observability Report
        self._log_observability_report()
        
        return self.metrics

    def _log_observability_report(self):
        """Requirement 9: Comprehensive metrics with threshold alerts."""
        logger.info("--- Discovery Observability Report ---")
        for k, v in self.metrics.items():
            logger.info(f"{k.replace('_', ' ').title()}: {v}")
        
        # Check threshold
        total_intent = len(self.adf_facts)
        if total_intent > 0:
            unresolved_rate = self.metrics["unresolved_intent_count"] / total_intent
            if unresolved_rate > 0.05:
                logger.warning(f"[Alert] Unresolved intent rate ({unresolved_rate:.1%}) exceeds 5% threshold!")
        
    def get_catalog_freshness(self) -> Dict[str, str]:
        """Fetch real-time freshness from Catalog."""
        existing_info = fetch_existing_tables()
        return {t['table'].lower(): t['last_altered'] for t in existing_info if t['table']}
