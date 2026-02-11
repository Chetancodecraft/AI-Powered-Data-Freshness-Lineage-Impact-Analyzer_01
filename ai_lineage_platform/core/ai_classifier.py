import google.generativeai as genai
import os
import json
import re
from typing import Dict, Optional
from config.settings import GEMINI_API_KEY, GEMINI_MODEL

# Configure Gemini if key is available
if GEMINI_API_KEY:
    genai.configure(api_key=GEMINI_API_KEY)

# Strict Keyword Patterns (Tier 1)
KEYWORD_BUCKETS = {
    "AUTHENTICATION": [
        r"auth", r"permission", r"access denied", r"unauthorized", r"forbidden", r"403", r"401", r"token"
    ],
    "FILE_NOT_FOUND": [
        r"notfound", r"pathnotfound", r"file not found", r"missing file", r"no such file"
    ],
    "SCHEMA_DRIFT": [
        r"schema", r"drift", r"mismatch", r"columns did not match", r"type mismatch", r"extra column"
    ],
    "INFRASTRUCTURE": [
        r"cluster", r"timeout", r"shutdown", r"terminated unexpectedly", r"internal error", r"resource exhausted", r"vm"
    ],
    "DATA_QUALITY": [
        r"null", r"constraint", r"duplicate", r"conversion failed", r"invalid data"
    ]
}

# Static Business Summaries for Tier 1
TIER1_SUMMARIES = {
    "AUTHENTICATION": "Connectivity loss due to invalid credentials or expired tokens. Access to source/sink systems is blocked.",
    "FILE_NOT_FOUND": "The expected data file was missing at the specified location. Possible upstream delay or accidental deletion.",
    "SCHEMA_DRIFT": "Incoming data format has changed (extra or missing columns). Upstream engineering changes likely broke the downstream contract.",
    "INFRASTRUCTURE": "A platform-level failure (e.g., cluster shutdown or timeout) interrupted execution. No data was processed.",
    "DATA_QUALITY": "Records failed validation rules (e.g., null in a critical field). Data rejected to prevent downstream pollution."
}

def classify_error_tier1(error_msg: str) -> Optional[str]:
    """Strict keyword scanning for high-confidence classification."""
    msg_lower = error_msg.lower()
    for category, patterns in KEYWORD_BUCKETS.items():
        for pattern in patterns:
            if re.search(pattern, msg_lower):
                return category
    return None

def classify_error_tier2_gemini(error_msg: str) -> Dict[str, str]:
    """Fallback to Gemini for business summary and complex classification."""
    if not GEMINI_API_KEY:
        return {"category": "UNKNOWN", "summary": "AI classification unavailable (No API Key)."}

    prompt = f"""
    Analyze the following technical error message from a data pipeline (ADF or Databricks).
    
    1. Categorize it into one of these buckets: AUTHENTICATION, FILE_NOT_FOUND, SCHEMA_DRIFT, INFRASTRUCTURE, DATA_QUALITY, CODE_EXCEPTION.
    2. Provide a 2-line "Business RCA" summary explaining the impact and high-level cause for a non-technical executive.

    Error: {error_msg}

    Output valid JSON:
    {{
      "category": "CATEGORY",
      "summary": "2-line business summary"
    }}
    """
    
    try:
        model = genai.GenerativeModel(GEMINI_MODEL or 'gemini-1.5-flash')
        response = model.generate_content(prompt)
        # Attempt to extract JSON from response
        match = re.search(r'\{.*\}', response.text, re.DOTALL)
        if match:
            return json.loads(match.group())
        return {"category": "CODE_EXCEPTION", "summary": "Action required. An unexpected technical failure occurred."}
    except Exception as e:
        return {"category": "UNKNOWN", "summary": f"Could not analyze error: {str(e)}"}

def classify_error_hybrid(error_msg: str) -> Dict[str, str]:
    """Hybrid strategy: Keyword match first, then LLM fallback."""
    if not error_msg or error_msg == "NA":
        return {"category": "SUCCESS", "summary": "Operation completed successfully."}

    # Tier 1
    tier1_cat = classify_error_tier1(error_msg)
    if tier1_cat:
        # Return static summary immediately - no LLM call for Tier 1
        return {
            "category": tier1_cat,
            "summary": TIER1_SUMMARIES.get(tier1_cat, "Action required. A known error pattern was detected.")
        }

    # Tier 2
    return classify_error_tier2_gemini(error_msg)
