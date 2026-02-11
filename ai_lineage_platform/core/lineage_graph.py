from dataclasses import dataclass, field
from typing import List, Dict, Optional, Set

@dataclass
class Node:
    id: str  # Format: prefix::name::run_id
    label: str
    type: str  # ADF_ACTIVITY, DATABRICKS_NOTEBOOK, UC_TABLE, ADLS_RESOURCE, SQL_SERVER, POWER_BI_REPORT
    metadata: Dict = field(default_factory=dict)

@dataclass
class Edge:
    source_id: str
    target_id: str
    type: str  # TRIGGERS, WRITES, READS
    status: str = "SUCCESS"  # SUCCESS, FAILED, NOT_TRIGGERED
    metadata: Dict = field(default_factory=dict)

class LineageGraph:
    def __init__(self):
        self.nodes: Dict[str, Node] = {}
        self.edges: List[Edge] = []

    def add_node(self, node: Node):
        if node.id not in self.nodes:
            self.nodes[node.id] = node

    def add_edge(self, edge: Edge):
        self.edges.append(edge)

    def to_dict(self) -> dict:
        """Serializes the graph for JSON persistence."""
        return {
            "nodes": [vars(n) for n in self.nodes.values()],
            "edges": [vars(e) for e in self.edges]
        }

    def print_graph(self):
        """Prints an eye-verifiable ASCII representation of the lineage DAG."""
        print("\n" + "="*20 + " LINEAGE GRAPH " + "="*20)
        
        # Group edges by source to find roots (ADF Activities)
        source_to_targets = {}
        for edge in self.edges:
            if edge.source_id not in source_to_targets:
                source_to_targets[edge.source_id] = []
            source_to_targets[edge.source_id].append(edge)

        # Roots are nodes with prefix 'adf::'
        roots = [nid for nid in self.nodes if nid.startswith("adf::")]
        
        if not roots:
            print("No graph roots found.")
            return

        for root_id in roots:
            node = self.nodes[root_id]
            print(f"\n{node.label}  ({node.id})")
            self._print_children(root_id, source_to_targets, indent="  ")
            
        print("\n" + "="*55)

    def _print_children(self, node_id: str, source_to_targets: dict, indent: str):
        edges = source_to_targets.get(node_id, [])
        for i, edge in enumerate(edges):
            is_last = (i == len(edges) - 1)
            marker = "└──▶" if is_last else "├──▶"
            
            target_node = self.nodes.get(edge.target_id)
            if not target_node:
                continue

            status_str = f" [{edge.status}]" if edge.status != "SUCCESS" else ""
            
            # RCA Integration
            rca_str = ""
            if edge.status != "SUCCESS" and "ai_rca" in target_node.metadata:
                ai = target_node.metadata["ai_rca"]
                rca_str = f" | RCA: {ai.get('category')} - {ai.get('summary')}"

            print(f"{indent}{marker} {target_node.label}{status_str}{rca_str}")
            
            # Recursive call for deeper levels (e.g., Notebook -> UC Table)
            new_indent = indent + ("    " if is_last else "│   ")
            self._print_children(edge.target_id, source_to_targets, new_indent)
