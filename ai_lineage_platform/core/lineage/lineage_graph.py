import logging
from typing import List, Dict, Set, Optional
from core.lineage.normalization import normalize_run_id

# Configure Logging
logger = logging.getLogger("LineageGraph")

class Edge:
    """Requirement 6 & 7: Minimal edge model for lineage representation."""
    def __init__(self, source: str, target: str, edge_type: str, timestamp: str, metadata: dict = None):
        self.source = source
        self.target = target
        self.edge_type = edge_type
        self.timestamp = timestamp
        self.metadata = metadata or {}

    def __repr__(self):
        return f"Edge({self.source} -> {self.target}, {self.edge_type}, @{self.timestamp})"

def build_edges(intent_data, execution_data, write_data, pbi_data=None) -> List[Edge]:
    """
    Requirement 7: Create edges ONLY if:
    - ADF activity succeeded
    - DBX job succeeded
    - table write detected
    """
    edges = []
    unresolved_writes = 0
    missing_run_ids = 0
    
    # Pre-process execution data into a status map
    dbx_status_map = {}
    if execution_data:
        for evt in execution_data:
            rid = normalize_run_id(evt.get('job_run_id'))
            if not rid: continue
            
            # Action 'runSucceeded' or 'runFailed'
            if evt['action'] == 'runSucceeded':
                dbx_status_map[rid] = 'Succeeded'
            elif evt['action'] == 'runFailed' and dbx_status_map.get(rid) != 'Succeeded':
                dbx_status_map[rid] = 'Failed'

    # 1. Build ADF -> DBX Edges (From Intent)
    if intent_data is not None and not intent_data.empty:
        for _, row in intent_data.iterrows():
            # Rule 7: ADF activity must succeed
            if row.get("activity_status") != "Succeeded":
                continue

            pipeline_name = row.get("pipeline_name", "Unknown")
            job_run_id = normalize_run_id(row.get("job_run_id"))
            act_type = row.get("activity_type", "")
            
            if "Databricks" in act_type:
                if job_run_id and str(job_run_id) != "None":
                    # Rule 7: DBX job must succeed
                    if dbx_status_map.get(job_run_id) == "Succeeded":
                        edges.append(Edge(
                            source=f"ADF:{pipeline_name}",
                            target=f"DBX:{job_run_id}",
                            edge_type="ADF_TO_DBX",
                            timestamp=row.get("activity_run_start") or row.get("pipeline_start"),
                            metadata={"pipeline_run_id": row.get("pipeline_run_id")}
                        ))
                else:
                    missing_run_ids += 1
                    logger.warning(f"[Graph] ADF Activity '{row.get('activity_name')}' missing runId (Status: Succeeded).")

    # 2. Build DBX -> TABLE Edges (From Writes)
    if write_data:
        for w in write_data:
            job_run_id = normalize_run_id(w.get("job_run_id"))
            table_name = w.get("table_name")
            if job_run_id and table_name:
                # Rule 7: DBX job must succeed
                if dbx_status_map.get(job_run_id) == "Succeeded":
                    edges.append(Edge(
                        source=f"DBX:{job_run_id}",
                        target=f"TABLE:{table_name}",
                        edge_type="DBX_TO_TABLE",
                        timestamp=w.get("write_time"),
                        metadata={"task_run_id": w.get("task_run_id")}
                    ))
            elif not table_name:
                unresolved_writes += 1
                logger.warning(f"[Graph] UC Write for Job '{job_run_id}' missing table_name.")

    # 4. Observability Metrics (Requirement 9)
    adf_to_dbx = len([e for e in edges if e.edge_type == "ADF_TO_DBX"])
    dbx_to_table = len([e for e in edges if e.edge_type == "DBX_TO_TABLE"])
    logger.info(f"[Graph] Built {len(edges)} success-only edges.")
    logger.info(f"[Graph] ADF->DBX: {adf_to_dbx} | DBX->TABLE: {dbx_to_table}")
    logger.info(f"[Graph] Unresolved writes: {unresolved_writes} | Missing runIds: {missing_run_ids}")
    
    return edges
    
    total_ops = adf_to_dbx + dbx_to_table + unresolved_writes
    if total_ops > 0 and (unresolved_writes / total_ops) > 0.05:
        logger.warning(f"[Graph] CRITICAL: Unresolved write rate ({(unresolved_writes/total_ops):.1%}) exceeds 5% threshold!")

    return edges

def get_adjacency_map(edges: List[Edge]) -> Dict[str, List[str]]:
    """
    Converts edge list to adjacency map for traversal.
    """
    graph = {}
    for edge in edges:
        if edge.source not in graph:
            graph[edge.source] = []
        if edge.target not in graph[edge.source]:
            graph[edge.source].append(edge.target)
    return graph

def propagate_impact(edges: List[Edge], failed_node: str) -> List[str]:
    """
    Traverses downstream from a failed node to find impacted assets.
    Constraint 4 & 5.
    """
    if not edges or not failed_node:
        return []

    graph = get_adjacency_map(edges)
    impacted = set()
    visited = set()
    
    # Failure Propagation Rules (Constraint 5)
    # We enforce strict traversal based on node prefix to ensure minimal graph remains clean
    
    queue = [failed_node]
    while queue:
        current = queue.pop(0)
        if current in visited:
            continue
        visited.add(current)
        
        # Add to impacted if it's not the root failed node
        if current != failed_node:
            impacted.add(current)
            
        # Get downstream neighbors
        for neighbor in graph.get(current, []):
            # Apply Constraint 5 rules
            if current.startswith("ADF:"):
                # ADF can propagate to DBX, TABLE, PBI (full chain)
                queue.append(neighbor)
            elif current.startswith("DBX:"):
                # DBX can propagate to TABLE, PBI
                if neighbor.startswith("TABLE:") or neighbor.startswith("PBI:"):
                    queue.append(neighbor)
            elif current.startswith("TABLE:"):
                # TABLE can propagate to PBI only
                if neighbor.startswith("PBI:"):
                    queue.append(neighbor)
            else:
                # Default traversal for unknown types or PBI (PBI is terminal)
                pass

    result = sorted(list(impacted))
    logger.info(f"[Impact] Failed node {failed_node}")
    logger.info(f"[Impact] Impacted assets: {result}")
    return result

def print_graph(edges: List[Edge]):
    """
    Prints a human-readable representation of the lineage graph.
    """
    print("\n================ LINEAGE GRAPH ================\n")

    if not edges:
        print("[Graph] No edges built.")
        return

    for edge in edges:
        print(f"{edge.source}  --({edge.edge_type})-->  {edge.target}")

    print("\n============= GRAPH SUMMARY =============")
    print(f"Total Edges: {len(edges)}")

    type_counts = {}
    for e in edges:
        type_counts[e.edge_type] = type_counts.get(e.edge_type, 0) + 1

    for k, v in sorted(type_counts.items()):
        print(f"{k}: {v}")

    print("=========================================\n")

def print_hierarchical_graph(edges: List[Edge]):
    """
    Requirement Output 3:
    ADF Pipeline
      └── DBX Runs
            ├── Tables
    """
    print("\n================ HIERARCHICAL LINEAGE GRAPH ================\n")
    if not edges:
        print("[Graph] No edges to display.")
        return

    # Build hierarchy: Pipeline -> Run -> Table
    hierarchy = {} # {pipeline: {run: [tables]}}
    
    # Identify all pipelines from ADF nodes
    adf_nodes = {e.source for e in edges if e.source.startswith("ADF:")}
    
    for pipe in sorted(adf_nodes):
        pipeline_name = pipe.split("ADF:")[1]
        hierarchy[pipeline_name] = {}
        
        # Find runs for this pipeline
        runs = [e.target for e in edges if e.source == pipe and e.target.startswith("DBX:")]
        for run in sorted(runs):
            run_id = run.split("DBX:")[1]
            # Find tables for this run
            tables = [e.target.split("TABLE:")[1] for e in edges if e.source == run and e.target.startswith("TABLE:")]
            hierarchy[pipeline_name][run_id] = sorted(tables)

    # Print
    for pipe, runs in hierarchy.items():
        print(f"ADF:{pipe}")
        for i, (run_id, tables) in enumerate(runs.items()):
            is_last_run = (i == len(runs) - 1)
            connector = "└──" if is_last_run else "├──"
            print(f"  {connector} DBX:{run_id}")
            
            for j, table in enumerate(tables):
                sub_connector = "    " if is_last_run else "│   "
                item_connector = "└──" if (j == len(tables) - 1) else "├──"
                print(f"  {sub_connector}  {item_connector} TABLE:{table}")

    print("\n==========================================================\n")
