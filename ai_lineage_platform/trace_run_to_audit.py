import requests
from config.settings import DATABRICKS_CONFIG

def trace_run_to_audit():
    token = DATABRICKS_CONFIG.get("token")
    host = DATABRICKS_CONFIG.get("host")
    warehouse_id = DATABRICKS_CONFIG.get("warehouse_id")
    
    # Step 1: Get a recent run ID from table_lineage
    query_lineage = "SELECT entity_run_id FROM system.access.table_lineage ORDER BY event_time DESC LIMIT 1"
    
    url = f"{host}/api/2.0/sql/statements"
    headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
    payload = {"statement": query_lineage, "warehouse_id": warehouse_id}

    try:
        response = requests.post(url, headers=headers, json=payload)
        response.raise_for_status()
        data = response.json()
        if data.get("status", {}).get("state") == "SUCCEEDED":
            run_id = data.get("result", {}).get("data_array", [])[0][0]
            print(f"Tracing Run ID: {run_id}")
            
            # Step 2: Find audit record for this run ID
            query_audit = f"""
            SELECT event_time, service_name, action_name, request_params 
            FROM system.access.audit 
            WHERE to_json(request_params) LIKE '%{run_id}%'
            LIMIT 5
            """
            payload["statement"] = query_audit
            response = requests.post(url, headers=headers, json=payload)
            response.raise_for_status()
            data_audit = response.json()
            if data_audit.get("status", {}).get("state") == "SUCCEEDED":
                print("\n--- Trace Audit Results ---")
                for row in data_audit.get("result", {}).get("data_array", []):
                    print(f"Time: {row[0]} | Service: {row[1]} | Action: {row[2]}")
                    print(f"Params: {row[3]}")
            else:
                print(f"Audit trace failed: {data_audit.get('status')}")
    except Exception as e:
        print(f"Error: {e}")

if __name__ == "__main__":
    trace_run_to_audit()
