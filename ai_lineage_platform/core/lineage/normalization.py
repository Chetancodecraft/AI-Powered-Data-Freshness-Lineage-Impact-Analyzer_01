import re
from typing import Any, Optional

def normalize_run_id(run_id_input: Any) -> Optional[str]:
    """
    Standardizes Databricks/ADF run IDs.
    - Converts to string
    - Strips whitespace
    - Removes URL fragments and path prefixes (e.g., /run/123 -> 123)
    """
    if run_id_input is None or str(run_id_input).lower() == 'none':
        return None
        
    s = str(run_id_input).strip()
    
    # CASE 1: Pattern /run/([0-9]+)
    match_run = re.search(r'/run/(\d+)', s)
    if match_run:
        return match_run.group(1)
        
    # CASE 2: Pattern job/([0-9]+)/run/([0-9]+)
    # We want the run ID, which usually comes after /run/
    match_job_run = re.search(r'job/\d+/run/(\d+)', s)
    if match_job_run:
        return match_job_run.group(1)
        
    # CASE 3: Pure Numeric ID in a string or numeric type
    match_numeric = re.search(r'(\d+)', s)
    if match_numeric and match_numeric.group(0) == s:
        return s
        
    # CASE 4: UUID pattern (for ADF Run IDs)
    match_uuid = re.search(r'([0-9a-fA-F-]{36})', s)
    if match_uuid:
        return match_uuid.group(1)
        
    return s
