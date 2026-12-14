"""All configuration comes from the environment. No keys: every client authenticates with
an Entra ID token from DefaultAzureCredential (the managed identity in Azure, `az login`
on a laptop)."""
import os


def _req(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise RuntimeError(f"missing environment variable {name}")
    return value


STORAGE_ACCOUNT_URL = _req("STORAGE_ACCOUNT_URL")        # https://<account>.blob.core.windows.net
COSMOS_ENDPOINT = _req("COSMOS_ENDPOINT")                # https://<account>.documents.azure.com:443/
OPENAI_ENDPOINT = _req("OPENAI_ENDPOINT")                # https://<custom-domain>.openai.azure.com/
OPENAI_DEPLOYMENT = os.environ.get("OPENAI_DEPLOYMENT", "ticket-triage")
OPENAI_API_VERSION = os.environ.get("OPENAI_API_VERSION", "2025-04-01-preview")
AI_REASONING_EFFORT = os.environ.get("AI_REASONING_EFFORT", "low")
AI_MAX_COMPLETION_TOKENS = int(os.environ.get("AI_MAX_COMPLETION_TOKENS", "600"))

COSMOS_DATABASE = os.environ.get("COSMOS_DATABASE", "support")
COSMOS_CONTAINER = os.environ.get("COSMOS_CONTAINER", "tickets")

INCOMING = os.environ.get("CONTAINER_INCOMING", "incoming")
PROCESSED = os.environ.get("CONTAINER_PROCESSED", "processed")
POISON = os.environ.get("CONTAINER_POISON", "poison")

POLL_SECONDS = float(os.environ.get("POLL_SECONDS", "10"))
# AI call budget: one call waits at most AI_TIMEOUT seconds, and a ticket gets at most
# AI_MAX_ATTEMPTS calls per pass before it is parked as "pending" for a later pass.
AI_TIMEOUT = float(os.environ.get("AI_TIMEOUT", "30"))
AI_MAX_ATTEMPTS = int(os.environ.get("AI_MAX_ATTEMPTS", "5"))
# After this many failed passes a ticket stops being retried and is marked "failed".
AI_MAX_PASSES = int(os.environ.get("AI_MAX_PASSES", "3"))

PORT = int(os.environ.get("PORT", "8000"))
