import json
import os
import logging

# Setup Logging
logger = logging.getLogger(__name__)

def update_remediation_plan(new_items, file_path="remediation_plan.json"):
    """
    Updates the remediation plan JSON file idempotently.
    Merges new items with existing ones using (table_name, failure_bucket) as a unique key.
    
    Args:
        new_items (list): List of dicts containing remediation details.
        file_path (str): Path to the remediation_plan.json file.
    """
    existing_items = []
    
    # 1. Load existing items if file exists
    if os.path.exists(file_path):
        try:
            with open(file_path, 'r') as f:
                content = f.read().strip()
                if content:
                    existing_items = json.loads(content)
                    if not isinstance(existing_items, list):
                        logger.warning(f"Unexpected format in {file_path}, expected list. Resetting.")
                        existing_items = []
        except (json.JSONDecodeError, IOError) as e:
            logger.error(f"Error reading {file_path}: {e}. Creating fresh plan.")
            existing_items = []

    # 2. Key-based merger
    # Key: (table_name, failure_bucket)
    plan_map = {}
    
    # Process existing items first
    for item in existing_items:
        key = (item.get('table_name'), item.get('failure_bucket'))
        if key[0] and key[1]:
            plan_map[key] = item
            
    # Process new items (overwrite if exists)
    for item in new_items:
        key = (item.get('table_name'), item.get('failure_bucket'))
        if key[0] and key[1]:
            plan_map[key] = item
        else:
            logger.warning(f"Skipping malformed remediation item: {item}")

    # 3. Write back to file
    final_items = list(plan_map.values())
    
    try:
        with open(file_path, 'w') as f:
            json.dump(final_items, f, indent=4)
        logger.info(f"Updated {file_path} with {len(new_items)} new items. Total items: {len(final_items)}")
    except IOError as e:
        logger.error(f"Failed to write to {file_path}: {e}")

if __name__ == "__main__":
    # Basic self-test
    logging.basicConfig(level=logging.INFO)
    test_items = [
        {"table_name": "test_table", "failure_bucket": "drift", "fix": "REPAIR"}
    ]
    update_remediation_plan(test_items, "test_plan.json")
    update_remediation_plan(test_items, "test_plan.json") # Should be idempotent
    if os.path.exists("test_plan.json"):
        os.remove("test_plan.json")
