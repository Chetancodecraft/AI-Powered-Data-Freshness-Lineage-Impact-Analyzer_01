import os
from dotenv import load_dotenv

# Calculate path to .env in the same folder as this script
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
ENV_PATH = os.path.join(BASE_DIR, ".env")

# Load .env file
load_dotenv(ENV_PATH)

# Azure Data Factory Configuration
ADF_CONFIG = {
    "subscription_id": os.environ.get("AZURE_SUBSCRIPTION_ID", "your-sub-id"),
    "resource_group": os.environ.get("AZURE_RESOURCE_GROUP", "your-rg"),
    "factory_name": os.environ.get("ADF_FACTORY_NAME", "your-adf-name"),
    "tenant_id": os.environ.get("AZURE_TENANT_ID"),
    "client_id": os.environ.get("AZURE_CLIENT_ID"),
    "client_secret": os.environ.get("AZURE_CLIENT_SECRET"),
    "bearer_token": os.environ.get("AZURE_BEARER_TOKEN")
}

# Databricks Configuration
DATABRICKS_CONFIG = {
    "host": os.environ.get("DATABRICKS_WORKSPACE_URL", "").rstrip("/"),
    "token": os.environ.get("DATABRICKS_TOKEN"),
    "warehouse_id": os.environ.get("DATABRICKS_WAREHOUSE_ID")
}

# Power BI Configuration
PBI_CONFIG = {
    "client_id": os.environ.get("PBI_CLIENT_ID"),
    "client_secret": os.environ.get("PBI_CLIENT_SECRET"),
    "tenant_id": os.environ.get("PBI_TENANT_ID")
}

GEMINI_API_KEY = os.environ.get("GEMINI_API_KEY")
GEMINI_MODEL = os.environ.get("GEMINI_MODEL", "gemini-1.5-flash")

ADF_DEBUG_MODE = os.environ.get("ADF_DEBUG_MODE", "False") == "True"

# Documentation:
# For Service Principal Auth, set: AZURE_TENANT_ID, AZURE_CLIENT_ID, AZURE_CLIENT_SECRET
# For Manual Token Auth, set: AZURE_BEARER_TOKEN

# Logging Configuration
LOG_LEVEL = os.environ.get("LOG_LEVEL", "DEBUG").upper()

def validate_config():
    """
    Validates required environment variables for ADF polling.
    """
    required_vars = [
        "AZURE_SUBSCRIPTION_ID", "AZURE_RESOURCE_GROUP", "ADF_FACTORY_NAME"
    ]
    missing = [var for var in required_vars if not os.environ.get(var)]
    if missing:
        raise ValueError(f"CRITICAL: Missing required environment variables: {', '.join(missing)}")
    print("[Config] Configuration validated successfully.")
