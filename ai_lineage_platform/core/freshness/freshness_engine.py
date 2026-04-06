import json
import os
import pandas as pd
from datetime import datetime, timezone, timedelta
from typing import List, Dict, Any, Optional
import logging

logger = logging.getLogger("FreshnessEngine")

class FreshnessEngine:
    def __init__(self, slo_config_path: str = "config/slo_config.json", persistence_provider=None):
        self.slo_config = self._load_slo_config(slo_config_path)
        self.persistence_provider = persistence_provider
        self.metrics = {
            "evaluated": 0,
            "healthy": 0,
            "at_risk": 0,
            "stale": 0,
            "unknown": 0
        }

    def _load_slo_config(self, path: str) -> Dict[str, Any]:
        if os.path.exists(path):
            with open(path, "r") as f:
                return json.load(f)
        return {"default_slo_minutes": 60, "overrides": {}}

    def get_slo(self, table_name: str) -> int:
        return self.slo_config.get("overrides", {}).get(table_name, self.slo_config.get("default_slo_minutes", 60))

    def run_freshness_check(self, lineage_facts: List[Dict[str, Any]], now: datetime = None) -> List[Dict[str, Any]]:
        """
        Step 1-4 Core Algorithm: 
        Evaluates table health based on latest success/failure/no-write facts.
        """
        if now is None:
            now = datetime.now(timezone.utc)
            
        health_registry = {} # table -> latest health record

        # Group facts by table to find the latest state
        for fact in lineage_facts:
            tbl = fact.get("target_name")
            if not tbl or tbl == "None" or tbl == "N/A":
                continue
                
            ts_str = fact.get("event_time")
            try:
                ts = pd.to_datetime(ts_str, utc=True)
            except:
                continue

            if tbl not in health_registry or ts > health_registry[tbl]['evaluation_time']:
                health_registry[tbl] = {
                    "table_name": tbl,
                    "last_attempt_time": ts,
                    "last_status": fact.get("status"), 
                    "write_status": fact.get("write_status"),
                    "last_successful_write": ts if fact.get("write_status") == "Linked" else health_registry.get(tbl, {}).get("last_successful_write"),
                    "evaluation_time": ts,
                    "upstream_job_run_id": fact.get("job_run_id")
                }

        results = []
        for tbl, data in health_registry.items():
            slo = self.get_slo(tbl)
            last_success = data.get("last_successful_write")
            last_status = data.get("last_status")
            write_status = data.get("write_status")
            
            freshness_mins = int((now - last_success).total_seconds() / 60) if last_success else None
            
            # Step 4: Evaluate Status
            status = "UNKNOWN"
            if last_status == "Failed":
                status = "STALE"
            elif write_status == "NoWrite":
                status = "STALE"
            elif last_success is None:
                status = "UNKNOWN"
            elif freshness_mins <= slo:
                status = "HEALTHY"
            else:
                status = "AT_RISK"

            # Update Metrics
            self.metrics["evaluated"] += 1
            self.metrics[status.lower()] += 1

            health_record = {
                "table_name": tbl,
                "last_successful_write": last_success.isoformat() if last_success else None,
                "last_attempt_time": data["last_attempt_time"].isoformat(),
                "last_status": last_status,
                "freshness_minutes": freshness_mins,
                "slo_minutes": slo,
                "freshness_status": status,
                "upstream_job_run_id": data["upstream_job_run_id"],
                "evaluation_time": now.isoformat()
            }
            results.append(health_record)

        self._log_metrics()
        
        if self.persistence_provider:
            self.persistence_provider.save_table_health(results)
            
        return results

    def _log_metrics(self):
        logger.info(f"[Freshness] Tables evaluated: {self.metrics['evaluated']}")
        logger.info(f"[Freshness] Healthy: {self.metrics['healthy']} | AtRisk: {self.metrics['at_risk']} | Stale: {self.metrics['stale']} | Unknown: {self.metrics['unknown']}")
        
        if self.metrics["evaluated"] > 0:
            stale_rate = self.metrics["stale"] / self.metrics["evaluated"]
            if stale_rate > 0.10:
                logger.warning(f"[Freshness] ALERT: Stale table rate ({stale_rate:.1%}) exceeds 10% threshold!")
