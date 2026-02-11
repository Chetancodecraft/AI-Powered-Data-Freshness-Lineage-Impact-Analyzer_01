import requests
from config.settings import DATABRICKS_CONFIG
import json

def broad_adf_search():
    token = DATABRICKS_CONFIG.get("token")
    host = DATABRICKS_CONFIG.get("host")
    warehouse_id = DATABRICKS_CONFIG.get("warehouse_id")
    
    # Searching for 'adf' string anywhere in request_params keys or values
    # Since it's a map, we can cast to string for broad search
    query = """
    SELECT event_time, action_name, request_params 
    FROM system.access.audit 
    WHERE service_name = 'jobs' 
    AND (to_json(request_params) LIKE '%adf%' OR to_json(request_params) LIKE '%pipeline%')
    LIMIT 10
    """
    
    url = f"{host}/api/2.0/sql/statements"
    headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
    payload = {"statement": query, "warehouse_id": warehouse_id}

    try:
        response = requests.post(url, headers=headers, json=payload)
        response.raise_for_status()
        data = response.json()
        if data.get("status", {}).get("state") == "SUCCEEDED":
            print("\n--- Broad ADF Search Results ---")
            for row in data.get("result", {}).get("data_array", []):
                print(f"Time: {row[0]} | Action: {row[1]}")
                print(f"Params: {row[2]}")
        else:
            print(f"No results or query failed: {data.get('status')}")
    except Exception as e:
        print(f"Error: {e}")

if __name__ == "__main__":
    broad_adf_search()
