#!/usr/bin/env bash
# Provision everything for the pipeline and run it in Azure Container Instances.
# Every data-plane permission is an Entra role assignment: storage shared keys, Cosmos DB
# keys and the Azure OpenAI key are all switched off, so there is no key to leak.
#
# Usage: infra/deploy.sh            (needs az login, docker with buildx)
# Names are written to infra/.env (git-ignored) so the other scripts can reuse them.
set -euo pipefail
cd "$(dirname "$0")/.."

RG=${RG:-rg-cc-a4-quirce}
REGION=${REGION:-swedencentral}          # allowed by the subscription's region policy, and offers the model
SUFFIX=${SUFFIX:-$RANDOM}
ST=stcca4q$SUFFIX
COSMOS=cosmos-cc-a4-q$SUFFIX
AOAI=aoai-cc-a4-q$SUFFIX
ACR=crcca4q$SUFFIX
ID=id-cc-a4
DEPLOYMENT=ticket-triage
MODEL=${MODEL:-gpt-5.4-mini}             # GA, and this subscription has quota for it (see README)
MODEL_VERSION=${MODEL_VERSION:-2026-03-17}
DOCKER=${DOCKER:-docker}             # e.g. DOCKER="sudo docker"
TPM_THOUSANDS=${TPM_THOUSANDS:-3}         # 3 = 3,000 tokens and 3 requests per minute: deliberately tiny (see README)

cat > infra/.env <<EOF
RG=$RG
REGION=$REGION
ST=$ST
COSMOS=$COSMOS
AOAI=$AOAI
ACR=$ACR
EOF

ME=$(az ad signed-in-user show --query id -o tsv)

echo "== resource group"
az group create -n "$RG" -l "$REGION" -o none

echo "== identity the container runs as"
az identity create -g "$RG" -n "$ID" -l "$REGION" -o none
ID_ID=$(az identity show -g "$RG" -n "$ID" --query id -o tsv)
ID_PRINCIPAL=$(az identity show -g "$RG" -n "$ID" --query principalId -o tsv)
ID_CLIENT=$(az identity show -g "$RG" -n "$ID" --query clientId -o tsv)

echo "== storage: StorageV2, LRS, Hot, shared keys off"
az storage account create -g "$RG" -n "$ST" -l "$REGION" --kind StorageV2 --sku Standard_LRS \
  --access-tier Hot --allow-shared-key-access false --allow-blob-public-access false \
  --min-tls-version TLS1_2 -o none
ST_ID=$(az storage account show -g "$RG" -n "$ST" --query id -o tsv)
# Lifecycle: processed tickets are read once by the worker, then almost never: Cool after
# 30 days, Archive after 180. Rejected files are kept 90 days for diagnosis, then deleted.
az storage account management-policy create -g "$RG" --account-name "$ST" --policy @infra/lifecycle.json -o none
for P in "$ID_PRINCIPAL" "$ME"; do
  az role assignment create --assignee-object-id "$P" --assignee-principal-type \
    $([ "$P" = "$ME" ] && echo User || echo ServicePrincipal) \
    --role "Storage Blob Data Contributor" --scope "$ST_ID" -o none
done

echo "== Cosmos DB for NoSQL: serverless, local (key) auth disabled"
az cosmosdb create -g "$RG" -n "$COSMOS" --locations regionName="$REGION" \
  --capabilities EnableServerless --disable-local-auth true -o none
az cosmosdb sql database create -g "$RG" -a "$COSMOS" -n support -o none
az cosmosdb sql container create -g "$RG" -a "$COSMOS" -d support -n tickets \
  --partition-key-path /customerId --idx @infra/indexing.json -o none
# Built-in "Cosmos DB Built-in Data Contributor" (data plane), scoped to the account.
for P in "$ID_PRINCIPAL" "$ME"; do
  az cosmosdb sql role assignment create -g "$RG" -a "$COSMOS" --scope / \
    --principal-id "$P" --role-definition-id 00000000-0000-0000-0000-000000000002 -o none
done

echo "== Azure AI Foundry (Azure OpenAI): custom domain for Entra auth, keys off"
az cognitiveservices account create -g "$RG" -n "$AOAI" -l "$REGION" --kind OpenAI --sku S0 \
  --custom-domain "$AOAI" --yes -o none
az resource update --ids "$(az cognitiveservices account show -g "$RG" -n "$AOAI" --query id -o tsv)" \
  --set properties.disableLocalAuth=true -o none
az cognitiveservices account deployment create -g "$RG" -n "$AOAI" --deployment-name "$DEPLOYMENT" \
  --model-name "$MODEL" --model-version "$MODEL_VERSION" --model-format OpenAI \
  --sku-name DataZoneStandard --sku-capacity "$TPM_THOUSANDS" -o none
AOAI_ID=$(az cognitiveservices account show -g "$RG" -n "$AOAI" --query id -o tsv)
for P in "$ID_PRINCIPAL" "$ME"; do
  az role assignment create --assignee-object-id "$P" --assignee-principal-type \
    $([ "$P" = "$ME" ] && echo User || echo ServicePrincipal) \
    --role "Cognitive Services OpenAI User" --scope "$AOAI_ID" -o none
done

echo "== blob containers (created with my Entra identity, not a key)"
for C in incoming processed poison; do
  for i in 1 2 3 4 5 6; do   # the role assignment above can take a minute to apply
    az storage container create --account-name "$ST" -n "$C" --auth-mode login -o none 2>/dev/null && break
    sleep 20
  done
done

echo "== registry, image (linux/amd64 for ACI), pull by identity"
az acr create -g "$RG" -n "$ACR" -l "$REGION" --sku Basic -o none
az role assignment create --assignee-object-id "$ID_PRINCIPAL" --assignee-principal-type ServicePrincipal \
  --role AcrPull --scope "$(az acr show -n "$ACR" --query id -o tsv)" -o none
$DOCKER buildx build --platform linux/amd64 -t "$ACR.azurecr.io/cc-a4-pipeline:1.0" --load .
az acr login -n "$ACR" --expose-token --query accessToken -o tsv |
  $DOCKER login "$ACR.azurecr.io" -u 00000000-0000-0000-0000-000000000000 --password-stdin
$DOCKER push "$ACR.azurecr.io/cc-a4-pipeline:1.0"
$DOCKER logout "$ACR.azurecr.io"

echo "== run it: worker + query API in one container group"
sleep 30   # let the role assignments propagate before the first pull and token request
az container create -g "$RG" -n aci-cc-a4 -l "$REGION" --os-type Linux \
  --image "$ACR.azurecr.io/cc-a4-pipeline:1.0" --cpu 1 --memory 1.5 \
  --ports 8000 --ip-address Public --restart-policy OnFailure \
  --acr-identity "$ID_ID" --assign-identity "$ID_ID" \
  --environment-variables \
    AZURE_CLIENT_ID="$ID_CLIENT" \
    STORAGE_ACCOUNT_URL="https://$ST.blob.core.windows.net" \
    COSMOS_ENDPOINT="https://$COSMOS.documents.azure.com:443/" \
    OPENAI_ENDPOINT="https://$AOAI.openai.azure.com/" \
    OPENAI_DEPLOYMENT="$DEPLOYMENT" POLL_SECONDS=10 -o none

IP=$(az container show -g "$RG" -n aci-cc-a4 --query ipAddress.ip -o tsv)
echo "IP=$IP" >> infra/.env
echo "query API: http://$IP:8000"
