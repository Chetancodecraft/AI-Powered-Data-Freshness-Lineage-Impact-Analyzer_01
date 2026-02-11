import json
import os

STATE_FILE = "lineage_state.json"

def save_state(graph_data: dict, sla_report: list):
    """Saves the current lineage graph and SLA status to a JSON file."""
    state = {
        "last_updated": str(os.path.getmtime(STATE_FILE)) if os.path.exists(STATE_FILE) else "Now",
        "graph": graph_data,
        "sla_report": sla_report
    }
    with open(STATE_FILE, "w") as f:
        json.dump(state, f, indent=2)
    print(f"[State] Saved lineage state to {STATE_FILE}")

def load_state() -> dict:
    """Loads the lineage state from JSON."""
    if not os.path.exists(STATE_FILE):
        return {"graph": {"nodes": [], "edges": []}, "sla_report": []}
    
    with open(STATE_FILE, "r") as f:
        return json.load(f)
