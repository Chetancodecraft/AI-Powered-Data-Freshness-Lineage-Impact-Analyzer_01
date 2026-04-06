import sys
import os

# Add project root to path
sys.path.append(os.path.dirname(os.path.abspath(__file__)))

from core.ai_classifier import classify_error

def test_groq_api():
    print("Testing Groq API connectivity...")
    test_error = "java.sql.SQLException: Access denied for user 'admin'@'10.0.0.5' (using password: YES)"
    test_context = {
        "pipeline": "Test_Pipeline",
        "task": "Test_Task",
        "notebook_path": "/test/autoscale_notebook"
    }
    
    print(f"Sending test error: {test_error}")
    try:
        result = classify_error(test_error, test_context)
        print("\n--- API Response ---")
        print(f"Bucket : {result.get('bucket')}")
        print(f"Summary: {result.get('summary')}")
        print("--------------------")
        
        if result.get('bucket') != "UNKNOWN":
            print("\nSUCCESS: API is responding and classifying correctly.")
        else:
            print("\nWARNING: API returned UNKNOWN. Check API key or connection.")
            
    except Exception as e:
        print(f"\nFAILED: Error during API call: {e}")

if __name__ == "__main__":
    test_groq_api()
