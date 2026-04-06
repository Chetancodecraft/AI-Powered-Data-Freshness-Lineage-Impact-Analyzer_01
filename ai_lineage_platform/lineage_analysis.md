# End-to-End Lineage System: Architecture & Analysis

This document provides a detailed technical breakdown of the lineage system implemented to track data freshness, detect failures, and perform Root Cause Analysis (RCA) across the Azure data stack.

---

## 1. End-to-End Data Flow Architecture

The system implements a deterministic metadata discovery engine that traces lineage from ingestion to consumption.

### Pipeline Hierarchy
- **Azure Data Factory (ADF)**: Acts as the primary orchestrator. Triggers can be Schedule-based, Manual, or Pipeline-triggered.
- **Databricks Jobs/Notebooks**: ADF activities trigger Databricks Job Runs or Notebook executions. Metadata includes `run_id`, `job_id`, and `notebook_path`.
- **Unity Catalog (UC) Tables**: Databricks tasks perform writes to UC tables. These writes are captured via the `system.access.table_lineage` audit logs.
- **Power BI Reports**: Downstream reports are mapped to UC tables using discovery metadata, enabling full impact visibility.

### Lineage Correlation Logic
The system correlates ADF and Databricks using a **Temporal & Contextual Matching Algorithm**:
1. **Explicit Linkage**: ADF activity output often contains the Databricks `runId`. This is the primary key for deterministic linking.
2. **Implicit correlation**: If explicit IDs are missing, the system matches by `notebook_path` and a time-buffer (default 10 mins).

---

## 2. Table Freshness & SLA Logic

### Calculation Methodology
Freshness is calculated in real-time by querying the latest write event for every table in the Unity Catalog.

- **Metric**: `Latency = Now() - Last_Write_Event_Time`
- **SLA Threshold**: Default is set to **60 minutes**.
- **Statuses**:
  - `HEALTHY`: Latency < SLA and latest upstream run succeeded.
  - `STALE`: Latency > SLA.
  - `AT_RISK`: Upstream failure detected (even if current data is technically within SLA).
  - `SUSPICIOUS`: Latest job run succeeded, but no row-write was recorded (detected via `system.access.table_lineage`).

---

## 3. RCA & Failure Classification

Failures are classified using a **Hybrid AI Strategy** in `ai_classifier.py`:

### Failure Buckets
| Bucket | Detection Logic | Description |
| :--- | :--- | :--- |
| **Secret / Auth Failure** | Keywords: *auth, 403, unauthorized* | Credentials expired or missing permissions. |
| **Integration Issue** | Keywords: *timeout, cluster shutdown* | Platform-level connectivity or resource issues. |
| **Schema Drift** | Keywords: *drift, mismatch, extra column* | Upstream format change broke the contract. |
| **Data Quality Issue** | Keywords: *null constraint, invalid data* | Records failed validation rules. |
| **SQL Generation Error**| Keywords: *parse error, syntax* | Logic error in the transformation layer. |

### RCA Engine Workflow
1. **Tier 1 (Deterministic)**: Regex-based keyword matching for high-confidence categorization.
2. **Tier 2 (Probabilistic)**: Fallback to **Grok/LLM** for complex, multi-line error logs to generate a "Business RCA" for executives.

---

## 4. Impact Analysis & Remediation

### Generating `impact_analysis.json`
The system performs a Breadth-First Search (BFS) on the `downstream_graph`:
- Identifies every table impacted by a stale or failed upstream asset.
- Maps impacted tables to specific Power BI reports.
- Calculates a **Freshness Risk Score** based on the severity of the delay.

### Remediation & Self-Healing
1. **Plan Generation**: `remediation_plan.json` is updated idempotently.
2. **Key-based Merging**: Uses `(table_name, failure_bucket)` as a unique key to prevent duplicate instructions for the same recurring issue.
3. **Actionable Fixes**: AI generates SQL patches (`ALTER TABLE`, `UPDATE`) or ADF JSON snippets for immediate manual or automated application.

---

## 5. Edge Cases & Technical Risks

- **Partial Writes**: If an ADF pipeline with multiple activities fails mid-way, downstream tables are marked `AT_RISK` with reasoning: *"Partial write due to upstream fatigue"*.
- **Silent Success (The "Ghost" Write)**: A job reporting "Success" but producing zero rows. Detected by comparing `Expected Outputs` vs `Actual UC Writes`.
- **Race Conditions**: Handled by polling with exponential backoff on Databricks SQL Warehouse API to ensure audit logs are committed before analysis starts.
- **Idempotency**: All reporting and remediation updates use unique keys to ensure the dashboard doesn't "flap" during rapid retries.

---

## 6. Technical Lead FAQ

**Q: How do you handle schema drift specifically?**  
A: Detected via regex patterns. The RCA engine then triggers the AI to generate a specific `ALTER TABLE` SQL stub in the remediation plan to re-align the schema.

**Q: How is the lineage graph generated?**  
A: By merging design-time intent (ADF JSON) with runtime facts (Unity Catalog Audit). This ensures We see both *what should happen* and *what actually happened*.

**Q: What if the Databricks Audit logs are delayed?**  
A: The system uses a sliding discovery window (default 48h) and a polling retry mechanism. If logs are still missing, the table is marked as `STALE (Metadata Gap)`.

**Q: How can this be extended for Snowflake or Synapse?**  
A: The `ingestion/` layer is modular. Adding `snowflake.py` would only require mapping its audit logs to the unified `LineageFact` schema used by the `SLA Manager`.

---

## Architecture Diagram

![Lineage Architecture Diagram](lineage_diagram.png)
