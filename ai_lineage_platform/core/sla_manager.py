from datetime import datetime, timezone, timedelta
from typing import Dict, List, Set

class SLAManager:
    def __init__(self, default_sla_hours: int = 24):
        self.default_sla = timedelta(hours=default_sla_hours)
        self.table_metadata = {} # table_name -> {last_updated, status, risk_type}
        self.dependencies = {} # child -> [parents]

    def register_pipeline_status(self, pipe_name: str, status: str):
        """Registers the health of an ADF pipeline."""
        key = f"ADF::{pipe_name}"
        self.table_metadata[key] = {
            "last_updated": datetime.now(timezone.utc).isoformat(),
            "status": "Healthy" if status == "Succeeded" else "At-Risk",
            "risk_type": "None" if status == "Succeeded" else "Pipeline Failure"
        }

    def register_run_risk(self, tables: List[str], run_status: str):
        """Mark tables as At-Risk if their generating run failed."""
        if run_status in ['runFailed', 'Failed']:
            for table in tables:
                if table not in self.table_metadata:
                    self.register_table_status(table, "NA")
                self.table_metadata[table]["status"] = "At-Risk"
                self.table_metadata[table]["risk_type"] = "Upstream ADF Failure"

    def register_table_status(self, table_name: str, last_updated_iso: str):
        """Calculates initial health based on last updated timestamp."""
        if not table_name: return
        try:
            # Skip if already registered with a real timestamp
            if table_name in self.table_metadata and self.table_metadata[table_name].get("last_updated") != "NA":
                return

            if not last_updated_iso or last_updated_iso == "NA":
                self.table_metadata[table_name] = {
                    "last_updated": "NA",
                    "status": "At-Risk",
                    "risk_type": "Data Missing"
                }
                return

            last_updated = datetime.fromisoformat(last_updated_iso.replace('Z', '+00:00'))
            now = datetime.now(timezone.utc)
            staleness = now - last_updated

            status = "At-Risk" if staleness > self.default_sla else "Healthy"
            risk_type = "Stale" if status == "At-Risk" else "None"

            self.table_metadata[table_name] = {
                "last_updated": last_updated_iso,
                "status": status,
                "risk_type": risk_type,
                "staleness_hrs": round(staleness.total_seconds() / 3600, 1)
            }
        except Exception as e:
            print(f"[SLA] Error parsing timestamp for {table_name}: {e}")

    def add_dependency(self, child_table: str, parent_table: str):
        if not child_table or not parent_table or parent_table == "NA":
            return
            
        if child_table not in self.dependencies:
            self.dependencies[child_table] = []
        if parent_table not in self.dependencies[child_table]:
            self.dependencies[child_table].append(parent_table)
            
        # Ensure parent is tracked (if it's a table and not already registered)
        if parent_table not in self.table_metadata and not parent_table.startswith("ADF::"):
            self.register_table_status(parent_table, "NA")

    def propagate_risks(self):
        """Walks the graph to propagate risk from upstream to downstream."""
        # Simple iterative propagation
        changed = True
        while changed:
            changed = False
            for child, parents in self.dependencies.items():
                if child not in self.table_metadata:
                    continue
                
                # If already At-Risk (Stale), no need to propagate
                if self.table_metadata[child]["status"] == "At-Risk":
                    continue

                for parent in parents:
                    parent_meta = self.table_metadata.get(parent)
                    if parent_meta and parent_meta["status"] == "At-Risk":
                        self.table_metadata[child]["status"] = "At-Risk"
                        self.table_metadata[child]["risk_type"] = "Upstream Failure"
                        changed = True
                        break

    def get_report(self) -> List[dict]:
        report = []
        for table, meta in self.table_metadata.items():
            report.append({
                "Table": table,
                "Last Updated": meta.get("last_updated"),
                "Status": meta.get("status"),
                "Risk Type": meta.get("risk_type"),
                "Staleness (hrs)": meta.get("staleness_hrs", "NA"),
                "Upstream Dependencies": ", ".join(self.dependencies.get(table, []))
            })
        return report
