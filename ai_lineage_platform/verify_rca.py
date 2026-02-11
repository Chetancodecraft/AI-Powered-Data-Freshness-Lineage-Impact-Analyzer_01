from core.ai_classifier import classify_error_hybrid
import json

test_cases = [
    {
        "name": "Strict Match: Authentication",
        "error": "Error 403: Access Denied to the storage account."
    },
    {
        "name": "Strict Match: File Not Found",
        "error": "PathNotFound: The file at 'landing/sales.csv' does not exist."
    },
    {
        "name": "Strict Match: Schema Drift",
        "error": "The columns in the target table did not match the source schema."
    },
    {
        "name": "LLM Fallback: Complex Error",
        "error": "A transient error occurred while requesting a new executor from the pool provider. Please check cluster logs for 'OOM' signals."
    }
]

def run_tests():
    print("--- Hybrid RCA Classifier Verification ---\n")
    for case in test_cases:
        print(f"Test Case: {case['name']}")
        print(f"Error Message: {case['error']}")
        result = classify_error_hybrid(case['error'])
        print(f"Category: {result.get('category')}")
        print(f"Business RCA: {result.get('summary')}")
        print("-" * 50)

if __name__ == "__main__":
    run_tests()
