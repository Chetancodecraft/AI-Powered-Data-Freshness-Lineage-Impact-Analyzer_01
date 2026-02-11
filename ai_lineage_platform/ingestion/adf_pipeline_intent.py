import requests
from utils.auth import get_bearer_token

def get_pipeline_intent(config: dict, pipeline_name: str) -> dict:
    """
    Fetches the design-time definition of an ADF pipeline and extracts intent metadata.
    
    Returns:
        dict: activity_intent[activity_name] = { activity_type, expected_engine, expected_notebook }
    """
    sub = config.get("subscription_id")
    rg = config.get("resource_group")
    factory = config.get("factory_name")
    
    try:
        token = get_bearer_token(config)
    except Exception as e:
        print(f"[Intent] Auth Error: {e}")
        return {}

    headers = {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json"
    }

    url = f"https://management.azure.com/subscriptions/{sub}/resourceGroups/{rg}/providers/Microsoft.DataFactory/factories/{factory}/pipelines/{pipeline_name}?api-version=2018-06-01"
    
    try:
        response = requests.get(url, headers=headers, timeout=15)
        response.raise_for_status()
        pipeline_json = response.json()
        activities = pipeline_json.get("properties", {}).get("activities", [])
    except Exception as e:
        print(f"[Intent] Error fetching pipeline {pipeline_name}: {e}")
        return {}

    intent_map = {}
    for act in activities:
        name = act.get("name")
        act_type = act.get("type")
        
        # Determine intent based on activity type
        expected_engine = "ADF"
        expected_notebook = "NA"
        
        if act_type == "DatabricksNotebook":
            expected_engine = "Databricks"
            expected_notebook = act.get("typeProperties", {}).get("notebookPath", "Unknown")
        
        intent_map[name] = {
            "activity_type": act_type,
            "expected_engine": expected_engine,
            "expected_notebook": expected_notebook,
            "depends_on": [d.get("activity") for d in act.get("dependsOn", [])]
        }
        
    return intent_map
