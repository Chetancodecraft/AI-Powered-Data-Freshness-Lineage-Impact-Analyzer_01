import sys
import os

# Add project root to path
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from core.impact.ai_classifier import classify_error, generate_remediation

def test_gemini():
    print("Testing Gemini Integration...")
    
    error_msg = "Table 'gold_orders' has 5 extra columns that do not match the target schema."
    context = {
        "pipeline": "PL_SALES_AGG",
        "task": "Load_Gold_Orders",
        "table_name": "gold_orders"
    }
    
    print(f"\n[Test 1] Classifying Error: '{error_msg}'")
    classification = classify_error(error_msg, context)
    print(f"Result: {classification}")
    
    if classification['bucket'] != 'UNKNOWN':
        print(f"\n[Test 2] Generating Remediation for: {classification['bucket']}")
        remediation = generate_remediation(classification['bucket'], error_msg, context)
        print(f"Result: {remediation}")
    else:
        print("\n[!] Classification failed (Check API Key/Model).")

if __name__ == "__main__":
    test_gemini()
