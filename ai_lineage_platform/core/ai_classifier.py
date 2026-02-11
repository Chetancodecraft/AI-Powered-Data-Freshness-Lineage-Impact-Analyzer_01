import requests
import json
import re
from typing import Dict, Optional
from config.settings import GROK_API_KEY, GROK_API_ENDPOINT, GROK_MODEL

# Strict Keyword Patterns (Tier 1)
KEYWORD_BUCKETS = {
    "Secret / Authentication Failure": [
        r"auth", r"permission", r"access denied", r"unauthorized", r"forbidden", r"403", r"401", r"token", r"secret"
    ],
    "Integration / Connectivity Issue": [
        r"notfound", r"pathnotfound", r"file not found", r"missing file", r"no such file", 
        r"cluster", r"timeout", r"shutdown", r"terminated unexpectedly", r"internal error", r"resource exhausted", r"vm", r"connection"
    ],
    "Schema Drift": [
        r"schema", r"drift", r"mismatch", r"columns did not match", r"type mismatch", r"extra column"
    ],
    "Data Quality Issue": [
        r"null", r"constraint", r"duplicate", r"conversion failed", r"invalid data"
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

def classify_error_tier1(error_msg: str) -> Optional[str]:
    """Strict keyword scanning for high-confidence classification."""
    msg_lower = error_msg.lower()
    for category, patterns in KEYWORD_BUCKETS.items():
        for pattern in patterns:
            if re.search(pattern, msg_lower):
                return category
    return None

def classify_error_tier2_grok(error_msg: str, context: dict) -> Dict[str, str]:
    """Fallback to Grok (Llama 3.1) for business summary and complex classification."""
    if not GROK_API_KEY:
        return {"bucket": "UNKNOWN", "summary": "AI classification unavailable (No API Key)."}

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
    
    headers = {
        "Authorization": f"Bearer {GROK_API_KEY}",
        "Content-Type": "application/json"
    }
    
    payload = {
        "model": GROK_MODEL,
        "messages": [{"role": "user", "content": prompt}],
        "temperature": 0.1
    }

    try:
        response = requests.post(GROK_API_ENDPOINT, headers=headers, json=payload, timeout=10)
        response.raise_for_status()
        data = response.json()
        content = data['choices'][0]['message']['content']
        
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
    return classify_error_tier2_grok(error_msg, context)
