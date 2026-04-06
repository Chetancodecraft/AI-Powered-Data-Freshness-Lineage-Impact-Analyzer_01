import google.generativeai as genai
import json
import re
import time
from typing import Dict, Optional
from config.settings import GEMINI_API_KEY, GEMINI_MODEL

# Strict Keyword Patterns (Tier 1)
KEYWORD_BUCKETS = {
    "Secret / Authentication Failure": [
        r"auth", r"permission", r"access denied", r"unauthorized", r"forbidden", r"403", r"401", r"token", r"secret"
    ],
    "Integration / Connectivity Issue": [
        r"notfound", r"pathnotfound", r"file not found", r"missing file", r"no such file", 
        r"cluster", r"timeout", r"shutdown", r"terminated unexpectedly", r"internal error", r"resource exhausted", r"vm", r"connection",
        r"workload failure", r"skipped due to upstream", r"network"
    ],
    "Schema Drift": [
        r"schema", r"drift", r"mismatch", r"columns did not match", r"type mismatch", r"extra column"
    ],
    "Data Quality Issue": [
        r"null", r"constraint", r"duplicate", r"conversion failed", r"invalid data", r"assertion failed"
    ],
    "SQL Generation Error": [
        r"sql", r"syntax", r"parse error", r"generation error", r"compilation"
    ]
}

# Static Business Summaries for Tier 1
TIER1_SUMMARIES = {
    "Secret / Authentication Failure": "Connectivity loss due to invalid credentials or expired tokens. Access to source/sink systems is blocked.",
    "Integration / Connectivity Issue": "A platform-level or connectivity failure (e.g., cluster shutdown, missing file, or timeout) interrupted execution.",
    "Schema Drift": "Incoming data format has changed (extra or missing columns). Upstream engineering changes likely broke the downstream contract.",
    "Data Quality Issue": "Records failed validation rules (e.g., null in a critical field). Data rejected to prevent downstream pollution.",
    "SQL Generation Error": "Failed to generate valid SQL query. Likely due to complex logic or syntax errors in the transformation layer."
}

def call_grok_with_retry(payload: dict, headers: dict, timeout: int = 15, max_retries: int = 3) -> dict:
    """Helper to call Grok with exponential backoff for 429/500 errors."""
    for attempt in range(max_retries):
        try:
            response = requests.post(GROK_API_ENDPOINT, headers=headers, json=payload, timeout=timeout)
            
            if response.status_code == 429:
                wait_time = (2 ** attempt) + 1
                print(f"   [!] AI Rate Limit (429). Retrying in {wait_time}s...")
                time.sleep(wait_time)
                continue
                
            response.raise_for_status()
            return response.json()
        except Exception as e:
            if attempt == max_retries - 1:
                print(f"   [!] AI Call Fatal: {e}")
                return {}
            wait_time = (2 ** attempt) + 1
            print(f"   [!] AI Call Failed ({e}). Retrying in {wait_time}s...")
            time.sleep(wait_time)
    return {}

def classify_error_tier1(error_msg: str) -> Optional[str]:
    """Strict keyword scanning for high-confidence classification."""
    msg_lower = error_msg.lower()
    for category, patterns in KEYWORD_BUCKETS.items():
        for pattern in patterns:
            if re.search(pattern, msg_lower):
                return category
    return None

def classify_error_tier2_gemini(error_msg: str, context: dict) -> Dict[str, str]:
    """Fallback to Gemini for business summary and complex classification."""
    if not GEMINI_API_KEY:
        return {"bucket": "UNKNOWN", "summary": "AI classification unavailable (No API Key)."}

    # Configure Gemini
    genai.configure(api_key=GEMINI_API_KEY)
    model = genai.GenerativeModel(GEMINI_MODEL)

    prompt = f"""
    Analyze the following technical error message from a data pipeline context.
    
    Context:
    - Pipeline: {context.get('pipeline', 'N/A')}
    - Task: {context.get('task', 'N/A')}
    - Notebook: {context.get('notebook_path', 'N/A')}

    Error: {error_msg}

    1. Classify into ONE of these buckets: 
       - Schema Drift
       - SQL Generation Error
       - Data Quality Issue
       - Secret / Authentication Failure
       - Integration / Connectivity Issue
    
    2. Provide a 2-line "Business RCA" summary explaining the impact and high-level cause for a non-technical executive.

    Output valid JSON only:
    {{
      "bucket": "BUCKET_NAME",
      "summary": "2-line business summary"
    }}
    """

    try:
        response = model.generate_content(prompt)
        content = response.text
        
        # Attempt to extract JSON from response
        match = re.search(r'\{.*\}', content, re.DOTALL)
        if match:
            return json.loads(match.group())
        return {"bucket": "Integration / Connectivity Issue", "summary": "Action required. An unexpected technical failure occurred."}
    except Exception as e:
        return {"bucket": "UNKNOWN", "summary": f"Could not analyze error: {str(e)}"}

def classify_error(error_msg: str, context: dict = {}) -> Dict[str, str]:
    """Hybrid strategy: Keyword match first, then LLM fallback."""
    if not error_msg or error_msg == "NA":
        return {"bucket": "SUCCESS", "summary": "Operation completed successfully."}

    # Tier 1
    tier1_cat = classify_error_tier1(error_msg)
    if tier1_cat:
        # Return static summary immediately - no LLM call for Tier 1
        return {
            "bucket": tier1_cat,
            "summary": TIER1_SUMMARIES.get(tier1_cat, "Action required. A known error pattern was detected.")
        }

    # Tier 2
    return classify_error_tier2_gemini(error_msg, context)

def generate_remediation(bucket: str, error_msg: str, context: dict) -> Dict[str, any]:
    """
    Generate actionable fixes and PR stubs (SQL/JSON) using Gemini.
    """
    if not GEMINI_API_KEY:
        return {
            "proposed_fix": "AI Remediation unavailable (No API Key).",
            "pr_stub": {}
        }

    # Configure Gemini
    genai.configure(api_key=GEMINI_API_KEY)
    model = genai.GenerativeModel(GEMINI_MODEL)

    prompt = f"""
    You are a Senior Data Engineer. Suggest a concrete fix for this pipeline failure.
    
    Context:
    - Failure Bucket: {bucket}
    - Pipeline/Task: {context.get('pipeline', 'N/A')} / {context.get('task', 'N/A')}
    - Error: {error_msg}
    - Table: {context.get('table_name', 'Unknown')}
    
    Output a JSON object with:
    1. "proposed_fix": A plain language explanation of the fix.
    2. "pr_stub": A dictionary containing ONE of the following keys if applicable:
       - "sql": Valid SQL statement (e.g., ALTER TABLE, INSERT INTO) to fix schema/data issues.
       - "adf_json": JSON snippet to patch an ADF activity.
       - "cluster_config": Key-value pairs for cluster settings.
       - "manual_action": Text instructions if no code fix is possible.
       
    Rules:
    - If bucket is 'Schema Drift', provide an 'ALTER TABLE' SQL statement.
    - If bucket is 'Data Quality', provide a SQL fix or 'UPDATE' statement.
    - If bucket is 'Integration', suggest a 'manual_action' or retry config.
    
    Output VALID JSON ONLY.
    """
    
    try:
        response = model.generate_content(prompt)
        content = response.text
        
        result = {}
        # Strategy 1: Extract from Markdown code block
        json_match = re.search(r'```json\s*(\{.*?\})\s*```', content, re.DOTALL)
        if json_match:
            result = json.loads(json_match.group(1))
        else:    
            # Strategy 2: Extract first JSON-like object (non-greedy)
            match = re.search(r'(\{.*?\})', content, re.DOTALL)
            if match:
                 try:
                     result = json.loads(match.group(1))
                 except:
                     pass
            
            if not result:
                # Strategy 3: Greedy fallback
                match = re.search(r'\{.*\}', content, re.DOTALL)
                if match:
                    result = json.loads(match.group())

        if result:
            # Normalize Output: Ensure 'pr_stub' exists
            if 'pr_stub' not in result:
                result['pr_stub'] = {}
                for key in ['sql', 'adf_json', 'cluster_config', 'manual_action']:
                    if key in result:
                        result['pr_stub'][key] = result.pop(key)
            return result
            
        return {
            "proposed_fix": "Could not parse AI response.",
            "pr_stub": {"manual_action": "Check logs manually."}
        }
    except Exception as e:
        print(f"[AI Error] {e}") # Print to stderr for debugging
        return {
            "proposed_fix": f"AI Generation Failed: {str(e)}",
            "pr_stub": {}
        }
