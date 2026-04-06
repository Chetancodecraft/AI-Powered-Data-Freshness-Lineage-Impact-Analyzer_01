import sys
import os
import pandas as pd
import logging

# Add project root to sys.path
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from core.lineage_graph import build_edges, propagate_impact, Edge

# Configure Logging
logging.basicConfig(level=logging.INFO)

def test_dbx_failure():
    print("\n--- Test 1: DBX Failure ---")
    intent_data = pd.DataFrame([{
        "pipeline_name": "Sales_Pipeline",
        "job_run_id": "12345",
        "activity_type": "DatabricksNotebook",
        "activity_name": "IngestTask",
        "pipeline_run_id": "adf_run_1"
    }])
    
    write_data = [
        {"job_run_id": "12345", "table_name": "bronze.sales"},
        {"job_run_id": "12345", "table_name": "silver.sales"}
    ]
    
    edges = build_edges(intent_data, [], write_data)
    impacted = propagate_impact(edges, "DBX:12345")
    
    print(f"Impacted Assets: {impacted}")
    assert "TABLE:bronze.sales" in impacted
    assert "TABLE:silver.sales" in impacted
    print("Test 1 Passed.")

def test_missing_run_id():
    print("\n--- Test 2: Missing runId ---")
    intent_data = pd.DataFrame([{
        "pipeline_name": "Sales_Pipeline",
        "job_run_id": None, # Missing!
        "activity_type": "DatabricksNotebook",
        "activity_name": "MissingTask"
    }])
    
    edges = build_edges(intent_data, [], [])
    print(f"Total Edges: {len(edges)}")
    assert len(edges) == 0
    print("Test 2 Passed (Warning logged, engine continued).")

def test_no_table_writes():
    print("\n--- Test 3: No table writes ---")
    intent_data = pd.DataFrame([{
        "pipeline_name": "Empty_Pipeline",
        "job_run_id": "999",
        "activity_type": "DatabricksNotebook",
        "activity_name": "NoWriteTask"
    }])
    
    # Empty write data
    edges = build_edges(intent_data, [], [])
    print(f"Total Edges: {len(edges)}")
    assert len(edges) == 1
    assert edges[0].edge_type == "ADF_TO_DBX"
    print("Test 3 Passed.")

def test_pbi_propagation():
    print("\n--- Test 4: PBI Propagation ---")
    edges = [
        Edge("ADF:P1", "DBX:100", "ADF_TO_DBX"),
        Edge("DBX:100", "TABLE:T1", "DBX_TO_TABLE"),
        Edge("TABLE:T1", "PBI:Dashboard", "TABLE_TO_PBI")
    ]
    
    # Test propagation from ADF
    impacted_adf = propagate_impact(edges, "ADF:P1")
    print(f"Impacted from ADF: {impacted_adf}")
    assert "DBX:100" in impacted_adf
    assert "TABLE:T1" in impacted_adf
    assert "PBI:Dashboard" in impacted_adf
    
    # Test propagation from TABLE
    impacted_table = propagate_impact(edges, "TABLE:T1")
    print(f"Impacted from TABLE: {impacted_table}")
    assert "PBI:Dashboard" in impacted_table
    assert "DBX:100" not in impacted_table
    
    print("Test 4 Passed.")

if __name__ == "__main__":
    test_dbx_failure()
    test_missing_run_id()
    test_no_table_writes()
    test_pbi_propagation()
