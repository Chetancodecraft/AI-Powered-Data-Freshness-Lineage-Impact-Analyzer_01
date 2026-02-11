import time
import os
from typing import Optional
from azure.identity import ManagedIdentityCredential, ClientSecretCredential, AzureCliCredential
from azure.core.exceptions import ClientAuthenticationError

# Global memory cache for the token
# Format: {"token": str, "expiry": float}
_TOKEN_CACHE = {}

def get_bearer_token(config: dict):
    """
    Acquires an Azure AD token.
    Priority 1: Managed Identity (System or User-Assigned)
    Priority 2: Service Principal (Client ID + Secret in config)
    Priority 3: Azure CLI (Local fallback)
    """
    global _TOKEN_CACHE
    
    # 1. Check Cache
    if _TOKEN_CACHE and _TOKEN_CACHE.get("expiry", 0) > time.time():
        return _TOKEN_CACHE["token"]

    client_id = config.get("client_id")
    tenant_id = config.get("tenant_id")
    client_secret = config.get("client_secret")

    # Priority 1: Managed Identity
    try:
        print("[Auth] Attempting Managed Identity auth...")
        credential = ManagedIdentityCredential(client_id=client_id)
        token_obj = credential.get_token("https://management.azure.com/.default")
        print("[Auth] Success: Authenticated via Managed Identity.")
        _TOKEN_CACHE = {"token": token_obj.token, "expiry": token_obj.expires_on - 60}
        return token_obj.token
    except Exception as mi_e:
        print(f"[Auth] Managed Identity unavailable.")

    # Priority 2: Service Principal
    if all([client_id, tenant_id, client_secret]) and not client_id.startswith("6d59"): # Crude check to avoid using MI as SP
        try:
            print(f"[Auth] Attempting Service Principal auth (Client: {client_id})...")
            credential = ClientSecretCredential(
                tenant_id=tenant_id,
                client_id=client_id,
                client_secret=client_secret
            )
            token_obj = credential.get_token("https://management.azure.com/.default")
            print("[Auth] Success: Authenticated via Service Principal.")
            _TOKEN_CACHE = {"token": token_obj.token, "expiry": token_obj.expires_on - 60}
            return token_obj.token
        except Exception as sp_e:
            print(f"[Auth] Service Principal auth failed.")

    # Priority 3: Azure CLI Fallback
    try:
        print("[Auth] Falling back to Azure CLI auth...")
        credential = AzureCliCredential()
        token_obj = credential.get_token("https://management.azure.com/.default")
        print("[Auth] Success: Authenticated via Azure CLI.")
        _TOKEN_CACHE = {"token": token_obj.token, "expiry": token_obj.expires_on - 60}
        return token_obj.token
    except Exception as cli_e:
        raise PermissionError(f"CRITICAL: All authentication methods failed. CLI Error: {cli_e}")
