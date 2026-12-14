#!/usr/bin/env bash
# Delete everything. AI deployments and databases keep billing until they are gone.
set -euo pipefail
cd "$(dirname "$0")/.."
source infra/.env
az group delete -n "$RG" --yes
az group exists -n "$RG"     # prints false when it is gone
