#!/usr/bin/env bash
# Delete everything. AI deployments and databases keep billing until they are gone.
set -euo pipefail
cd "$(dirname "$0")/.."
source infra/.env
az group delete -n "$RG" --yes
az group exists -n "$RG"     # prints false when it is gone
# A deleted Azure OpenAI account is soft-deleted for 48 hours; purge it so nothing lingers.
az cognitiveservices account purge -l "$REGION" -g "$RG" -n "$AOAI"
