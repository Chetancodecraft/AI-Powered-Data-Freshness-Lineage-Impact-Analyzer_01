import requests
from config.settings import DATABRICKS_CONFIG
from tabulate import tabulate

def find_run_now_audit():
    token = DATABRICKS_CONFIG.get("token")
    host = DATABRICKS_CONFIG.get("host")
    warehouse_id = DATABRICKS_CONFIG.get("warehouse_id")
    
    # Looking for action_name = 'runNow'
    query = """
    SELECT event_time, service_name, action_name, request_params 
    FROM system.access.audit 
    WHERE action_name = 'runNow'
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
            print("\n--- runNow Audit Sample ---")
            columns = [c['name'] for c in data.get("result", {}).get("schema", {}).get("columns", [])]
            print(tabulate(data.get("result", {}).get("data_array", []), headers=columns))
        else:
            print(f"Query failed: {data.get('status')}")
    except Exception as e:
        print(f"Error: {e}")

if __name__ == "__main__":
    find_run_now_audit()
