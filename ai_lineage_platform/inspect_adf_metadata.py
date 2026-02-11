import json
import requests
from config.settings import ADF_CONFIG
from utils.auth import get_bearer_token
from datetime import datetime, timedelta, timezone

def inspect_adf_activities():
    token = get_bearer_token(ADF_CONFIG)
    
    sub = ADF_CONFIG["subscription_id"]
    rg = ADF_CONFIG["resource_group"]
    factory = ADF_CONFIG["factory_name"]
    
    headers = {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json"
    }
    
    now = datetime.now(timezone.utc)
    start = now - timedelta(hours=48)
    
    query_url = f"https://management.azure.com/subscriptions/{sub}/resourceGroups/{rg}/providers/Microsoft.DataFactory/factories/{factory}/queryPipelineRuns?api-version=2018-06-01"
    payload = {
        "lastUpdatedAfter": start.isoformat(),
        "lastUpdatedBefore": now.isoformat()
    }
    
    resp = requests.post(query_url, headers=headers, json=payload)
    runs = resp.json().get("value", [])
    
    if not runs:
        print("No runs found.")
        return

    run = runs[0]
    run_id = run["runId"]
    pipeline_name = run["pipelineName"]
    print(f"Inspecting run: {run_id} for pipeline: {pipeline_name}")
    
    pipe_url = f"https://management.azure.com/subscriptions/{sub}/resourceGroups/{rg}/providers/Microsoft.DataFactory/factories/{factory}/pipelines/{pipeline_name}?api-version=2018-06-01"
    pipe_resp = requests.get(pipe_url, headers=headers)
    print("\nPipeline Definition:", json.dumps(pipe_resp.json(), indent=2))
    
    act_url = f"https://management.azure.com/subscriptions/{sub}/resourceGroups/{rg}/providers/Microsoft.DataFactory/factories/{factory}/pipelineruns/{run_id}/queryActivityRuns?api-version=2018-06-01"
    act_resp = requests.post(act_url, headers=headers, json=payload)
    activities = act_resp.json().get("value", [])
    
    for act in activities:
        print(f"\nActivity: {act.get('activityName')} ({act.get('activityType')})")
        # Print a few fields that might be useful
        for key in ['input', 'output']:
            print(f"{key}:", json.dumps(act.get(key), indent=2))

if __name__ == "__main__":
    inspect_adf_activities()
