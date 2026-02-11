import requests
from config.settings import DATABRICKS_CONFIG

def check_schema(table_name):
    token = DATABRICKS_CONFIG.get("token")
    host = DATABRICKS_CONFIG.get("host")
    warehouse_id = DATABRICKS_CONFIG.get("warehouse_id")
    
    query = f"DESCRIBE {table_name}"
    
    url = f"{host}/api/2.0/sql/statements"
    headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
    payload = {
        "statement": query,
        "warehouse_id": warehouse_id,
        "wait_timeout": "30s"
    }

    try:
        response = requests.post(url, headers=headers, json=payload)
        response.raise_for_status()
        data = response.json()
        if data.get("status", {}).get("state") == "SUCCEEDED":
            print(f"\n--- Schema: {table_name} ---")
            for row in data.get("result", {}).get("data_array", []):
                print(f"{row[0]}: {row[1]}")
        else:
            print(f"Query failed: {data.get('status')}")
    except Exception as e:
        print(f"Error checking {table_name}: {e}")

if __name__ == "__main__":
    check_schema("system.access.audit")
    check_schema("system.access.table_lineage")
