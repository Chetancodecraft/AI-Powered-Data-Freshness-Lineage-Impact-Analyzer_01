# Pure Lineage Discovery Engine (Refactored)
# Objective: Deterministic Lineage ADF -> Databricks -> Unity Catalog Tables
# Powered by core.lineage_engine.LineageBuilder

import os
import sys
import pandas as pd
import json
from datetime import datetime, timedelta, timezone
from collections import defaultdict

# Add project root to path
sys.path.append(os.path.dirname(os.path.abspath(__file__)))

from config.settings import DATABRICKS_CONFIG
from core.lineage.lineage_engine import LineageBuilder
from core.impact.ai_classifier import classify_error, generate_remediation
from core.notification.notifier import AlertManager
from core.impact.impact_engine import update_remediation_plan
from core.freshness.freshness_engine import FreshnessEngine

DISCOVERY_WINDOW_HOURS = 24

def parse_iso_time(ts):
    if not ts or pd.isna(ts): return None
    try:
        # Handle numeric epoch
        if isinstance(ts, (int, float)) or (isinstance(ts, str) and ts.isdigit()):
            dt = pd.to_datetime(int(ts), unit='ms', utc=True).to_pydatetime()
            if dt.year < 2010 or dt.year > 2030: return None
            return dt
        # standard ISO format handling
        return pd.to_datetime(ts, utc=True).to_pydatetime()
    except Exception as e:
        return None

def main():
    # 0. Define Dynamic Discovery Window
    now = datetime.now(timezone.utc)
    discovery_from = now - timedelta(hours=DISCOVERY_WINDOW_HOURS)
    discovery_to = now 
    
    print("\n" + "="*80)
    print("Dynamic Discovery Window (Stability filtered internally)")
    print(f"From : {discovery_from.isoformat()}")
    print(f"To   : {discovery_to.isoformat()}")
    print("="*80 + "\n")
    
    try:
        # ==========================================
        # 3-PHASE LINEAGE DISCOVERY
        # ==========================================
        print(f"[Discovery] Initializing Lineage Engine...")
        
        # Initialize SQLite Persistence for Demo
        from core.persistence.persistence_provider import SQLitePersistence
        persistence = SQLitePersistence("lineage.db")
        
        lb = LineageBuilder(
            window_hours=DISCOVERY_WINDOW_HOURS, 
            stability_window_minutes=10, 
            persistence_provider=persistence
        )
        
        # 3. RUN DISCOVERY (Execution-First v2)
        metrics = lb.run_discovery(discovery_from.isoformat(), discovery_to.isoformat())
        unified_lineage = lb.unified_lineage
        print(f"[Discovery] Emitted {metrics['lineage_facts_emitted']} facts ({metrics['writes_detected']} writes).")
        
        # 2. Get Real-time Catalog Freshness (Phase 3e)
        catalog_freshness = lb.get_catalog_freshness()
        
        # 3. Build Health Registry via Modular Engine
        print(f"[Discovery] Rebuilding Health Registry via FreshnessEngine...")
        freshness_engine = FreshnessEngine(persistence_provider=persistence)
        health_results = freshness_engine.run_freshness_check(unified_lineage, now=now)
        
        # Helper for Impact Analysis compatibility
        table_health_registry = {r['table_name']: r for r in health_results}
        
        # Identify incidents for AI analysis
        analysis_queue = []
        for r in health_results:
            if r['freshness_status'] in ['STALE', 'AT_RISK']:
                analysis_queue.append({
                    'job_run_id': r['upstream_job_run_id'],
                    'error': f"Status: {r['freshness_status']} | Last Status: {r['last_status']}",
                    'status_type': r['freshness_status'],
                    'table_name': r['table_name'],
                    'context_type': 'Freshness_Breach' if r['freshness_status'] == 'AT_RISK' else 'Execution_Failure'
                })

        # ==========================================
        # 5. RISK ASSESSMENT & IMPACT ANALYSIS
        # ==========================================
        print(f"\n[Discovery] Calculating Risk & SLA compliance...")
        
        impact_payload = []
        
        # Load Downstream Graph for Impact
        downstream_graph = defaultdict(list)
        try:
             # We can reuse the LineageBuilder's graph fetching or fetch purely T2T here
             from ingestion.databricks_uc import fetch_lineage_graph
             edges = fetch_lineage_graph(discovery_from.isoformat(), now.isoformat())
             for e in edges:
                 downstream_graph[e['source'].replace("TABLE:", "")].append(e['target'].replace("TABLE:", ""))
        except Exception:
             pass

        # Load PowerBI Map
        from ingestion.powerbi import fetch_pbi_lineage
        table_to_pbi = fetch_pbi_lineage()

        for tbl, reg in table_health_registry.items():
            status = reg['freshness_status']
            latency = reg['freshness_minutes']
            slo = reg['slo_minutes']
            
            # Calculate Downstream Impact
            impacted_tables = set()
            impacted_reports = []
            queue = [tbl]
            visited = {tbl}
            while queue:
                curr = queue.pop(0)
                if curr in table_to_pbi: impacted_reports.extend(table_to_pbi[curr])
                for child in downstream_graph.get(curr, []):
                    if child not in visited:
                        visited.add(child)
                        impacted_tables.add(child)
                        queue.append(child)

            row = {
                "table_name": tbl,
                "domain": tbl.split('.')[1] if '.' in tbl else "Unknown",
                "status": status,
                "freshness_risk": min(100, int(latency / slo * 100)) if latency and slo else 0,
                "last_write": reg['last_successful_write'],
                "last_attempt": reg['last_attempt_time'],
                "freshness_minutes": latency,
                "slo_minutes": slo,
                "failure_bucket": "SLA_BREACH" if status == "AT_RISK" else ("EXECUTION_FAILURE" if status == "STALE" else "None"),
                "rca_summary": "Pending Analysis...",
                "suggested_remediation": "Checking...",
                "downstream_tables": list(impacted_tables)[:5], # Top 5
                "impacted_reports": list(set(impacted_reports))
            }
            impact_payload.append(row)

        # ==========================================
        # 6. AI RCA & REMEDIATION (Using analysis_queue)
        # ==========================================
        rca_results = {}
        if analysis_queue:
            print(f"\n[AI-RCA] Analyzing {len(analysis_queue)} incidents with Llama 3.1...")
            # De-dupe analysis queue
            unique_contexts = {}
            for item in analysis_queue:
                key = (item.get('job_run_id'), item.get('error'))
                if key not in unique_contexts:
                     unique_contexts[key] = item
            
            # Limit analysis for speed
            contexts_to_analyze = list(unique_contexts.values())[:10]
            if len(unique_contexts) > 10:
                print(f"   [!] Limiting analysis to first 10 of {len(unique_contexts)} incidents.")

            for ctx in contexts_to_analyze:
                classification = classify_error(ctx['error'], ctx)
                remediation = generate_remediation(classification['bucket'], ctx['error'], ctx)
                rca_results[ctx.get('job_run_id')] = {
                    "summary": classification['summary'],
                    "fix": remediation.get('proposed_fix', 'Check upstream logs.')
                }

        # Merge RCA into Impact Payload
        for row in impact_payload:
            reg = table_health_registry.get(row['table_name'], {})
            job_id = reg.get('upstream_job_run_id')
            
            if job_id and job_id in rca_results:
                row['rca_summary'] = rca_results[job_id]['summary']
                row['suggested_remediation'] = rca_results[job_id]['fix']
            elif row['status'] in ['AT_RISK', 'STALE']:
                 row['rca_summary'] = f"{row['status']} detected. Freshness: {row.get('freshness_minutes') or 'Unknown'}m"
                 row['suggested_remediation'] = "Check upstream dependencies."

        # Save Output
        with open("impact_analysis.json", "w") as f:
            json.dump(impact_payload, f, indent=2)
        print(f"[Discovery] Saved impact_analysis.json ({len(impact_payload)} records)")
        
        # Save Lineage State Snapshot (Graph)
        state_snapshot = {
            "last_updated": now.timestamp(),
            "graph": {
                "nodes": [{"id": f"uc::{r['table_name']}", "label": r['table_name'], "type": "UC_TABLE"} for r in impact_payload],
                "edges": [] # (Simplified for now)
            }
        }
        with open("lineage_state.json", "w") as f:
            json.dump(state_snapshot, f, indent=2)
            
        # ==========================================
        # 7. NOTIFICATIONS
        # ==========================================
        print("\n[Notifier] Processing Impact Alerts...")
        try:
            Notifier = AlertManager()
            Notifier.process_alerts()
        except Exception as e:
            print(f"[Notifier] Failed: {e}")

    except Exception as e:
        print(f"\n[CRITICAL ERROR] Discovery failed: {e}")
        import traceback
        traceback.print_exc()

if __name__ == "__main__":
    main()
