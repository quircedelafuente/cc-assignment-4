# Assignment 4 — Data pipeline and scale

**Name:** Quirce de la Fuente
**Campus:** Segovia

## What this is

A small support-ticket pipeline built on Azure managed services. A ticket arrives as a JSON
file in **Blob Storage**; a worker validates it, writes its structured fields to **Cosmos DB
for NoSQL**, asks a **gpt-5.4-mini** deployment in **Azure AI Foundry (Azure OpenAI)** to
classify and summarise it, and stores the result on the same item. A small HTTP API
answers queries by customer, by ticket and by category.

No component holds a key. Shared-key access is disabled on the storage account,
local (key) auth is disabled on Cosmos DB and on the Azure OpenAI account, and the
container authenticates to all three, and to the registry it pulls from, with one
user-assigned **managed identity**.

```mermaid
flowchart LR
    U[Ticket JSON] -->|upload, Entra auth| IN[(Blob: incoming<br/>Hot tier)]
    subgraph ACI[Azure Container Instances · managed identity id-cc-a4]
      W[Worker<br/>poll every 10 s] 
      API[Query API<br/>Flask + waitress :8000]
    end
    IN --> W
    W -->|bad file + reason| PO[(Blob: poison<br/>deleted after 90 d)]
    W -->|move when done| PR[(Blob: processed<br/>Cool at 30 d, Archive at 180 d)]
    W -->|"1) upsert fields, ai.status=pending"| DB[(Cosmos DB NoSQL<br/>serverless · pk /customerId)]
    W -->|"2) classify + summarise<br/>retry on 429 / 5xx / timeout"| AI[Azure OpenAI<br/>gpt-5.4-mini · 3 RPM / 3K TPM]
    W -->|"3) update item, ai.status=done"| DB
    C[Client] -->|GET /tickets ...| API
    API -->|read only, never calls AI| DB
```

```
ticket.json ──► Blob "incoming" ──► worker ──► Cosmos DB (fields, ai.status=pending)
                                      │  └──► Azure OpenAI ──► Cosmos DB (category, priority,
                                      │                                     sentiment, summary)
                                      ├──► Blob "processed"   (or "poison" if invalid)
client ──► query API ──► Cosmos DB (reads only)
```

## Repository

| Path | What it is |
|:--|:--|
| `app/pipeline.py` | Ingest, validate, store, enrich, move. Idempotent per `ticketId`. |
| `app/ai.py` | The AI step: prompt, JSON-schema check, rate-limit and failure handling. |
| `app/api.py` | Query API and the worker thread. |
| `app/config.py` | Configuration, all from environment variables. |
| `infra/deploy.sh` | Every `az` command that builds the environment, in order. |
| `infra/lifecycle.json` | Blob lifecycle rules (tiering and expiry). |
| `infra/indexing.json` | Cosmos DB indexing policy. |
| `infra/destroy.sh` | Deletes the resource group. |
| `sample-data/` | Nine valid tickets from four customers (T-1009 was used for the failure test), and two invalid files. |
| `evidence/` | Captured output from the deployed system. |

## How to run it

Requirements: Azure CLI logged in, Docker with buildx, a subscription that permits one
of `germanywestcentral`, `switzerlandnorth`, `swedencentral`, `belgiumcentral`,
`italynorth` (mine does, through a policy), and the `Microsoft.Storage`,
`Microsoft.DocumentDB`, `Microsoft.CognitiveServices`, `Microsoft.ContainerRegistry`,
`Microsoft.ContainerInstance` and `Microsoft.ManagedIdentity` providers registered.

```bash
infra/deploy.sh                       # ~10 min; prints the API address and writes infra/.env
source infra/.env

# Ingest: upload tickets with your own Entra identity (no account key exists)
az storage blob upload-batch --account-name $ST -d incoming -s sample-data --auth-mode login

# Query (the worker polls every 10 s; enrichment follows a few seconds later)
curl "http://$IP:8000/tickets?customerId=C001"
curl "http://$IP:8000/tickets/T-1001?customerId=C001"
curl "http://$IP:8000/tickets?category=billing"
curl "http://$IP:8000/stats"
az container logs -g $RG -n aci-cc-a4

infra/destroy.sh                      # delete everything
```

To run the worker and API locally against the same resources, with your own `az login`
identity instead of the managed identity:

```bash
python -m venv .venv && .venv/bin/pip install -r requirements.txt
export STORAGE_ACCOUNT_URL=https://$ST.blob.core.windows.net \
       COSMOS_ENDPOINT=https://$COSMOS.documents.azure.com:443/ \
       OPENAI_ENDPOINT=https://$AOAI.openai.azure.com/
.venv/bin/python -m app.api
```

## Part A — Store and query

### Ingestion and storage

Tickets are uploaded to the `incoming` container of a StorageV2, LRS storage account. The
worker reads each one, and when it is finished moves it to `processed` (or to `poison`,
with the reason in the blob's metadata, if it cannot be parsed).

**Access tier: Hot for the account, Cool and Archive only through lifecycle rules.**
A blob in `incoming` lives for about ten seconds: it is written, read once and deleted.
Cool would make every one of those reads cost more, and Cool's 30-day minimum means a blob
deleted after ten seconds is billed as if it had stayed a month. Hot is right for that
traffic. What stays is `processed`: read once by the worker, then only for an audit or a
reprocessing run. `infra/lifecycle.json` moves it to Cool after 30 days and Archive after
180, where an hours-long rehydration is acceptable for a file nobody is waiting on. Files
in `poison` are only useful while someone is diagnosing them, so they expire after 90 days.

**No keys.** The account is created with `--allow-shared-key-access false`, so the
account keys and any SAS signed with them are rejected outright: even the containers were
created with `--auth-mode login`. The container's managed identity has *Storage Blob Data
Contributor* on this one account, and so does my user, for uploads.

### Database: Cosmos DB for NoSQL, serverless

One container, `support/tickets`. An item is one ticket:

```json
{
  "id": "T-1001", "customerId": "C001", "createdAt": "2026-12-01T09:14:00Z", "month": "2026-12",
  "channel": "email", "subject": "...", "body": "...",
  "category": "billing", "priority": "high", "sentiment": "negative", "summary": "...",
  "ai": { "status": "done", "passes": 1, "attempts": 1, "latencyMs": 2119, "tokens": 195,
          "model": "gpt-5.4-mini-2026-03-17", "enrichedAt": "..." }
}
```

**Partition key `/customerId`, chosen from the queries, not for uniqueness.** The queries
this system serves are, in order of frequency: a customer (or an agent on the phone with
them) listing that customer's tickets; reading one ticket, which always happens from that
list, so the customer is known; and an agent dashboard listing tickets by category. With
`/customerId`, the first is a single-partition query and the second a point read, both
priced by what they return, not by how big the container is. The third has to fan out to
every partition. That is the query this key makes slow, and Part C puts a number on it.
`ticketId` would have been unique and perfectly spread, and it would have made the most
common query, a customer's history, a fan-out instead.

**Indexing policy, also deliberate.** Cosmos indexes every path by default, and every
indexed path costs request units on every write. `infra/indexing.json` excludes `body` and
`summary`, the two long free-text fields no query filters on, and adds a composite index on
`(category ASC, createdAt DESC)` for the dashboard query, which is written as `WHERE category
= @k ORDER BY category ASC, createdAt DESC` so that its `ORDER BY` matches the composite
index path for path (the filter fixes `category`, so the order is still newest first).

**Serverless**, because the load is a few tickets a minute with long idle gaps: it bills
per request unit used and nothing while idle, where provisioned throughput bills its
minimum around the clock. Part C explains why it would not stay serverless at 50,000
queries a second.

**No keys.** The account is created with `--disable-local-auth true`, so its primary and
secondary keys do not work. Both identities get the built-in *Cosmos DB Built-in Data
Contributor* data-plane role. A control-plane role such as Contributor would not let either
of them read a single item.

### Query endpoint

`app/api.py`, served by waitress from the same container as the worker. It only reads
Cosmos DB, and each response includes the request units the query was charged:

| Request | Query shape |
|:--|:--|
| `GET /tickets?customerId=C001` | single partition |
| `GET /tickets/T-1001?customerId=C001` | point read; `customerId` is required because it is the partition key |
| `GET /tickets?category=billing` | cross-partition |
| `GET /stats` | counts by AI status |

`requestCharge` is read from the SDK's last-response headers on the shared container client.
For a query that needs several pages it is the charge of the last page, and with eight
waitress threads (and the worker's poll) sharing the client it could belong to a concurrent
call. The evidence queries were run one at a time, each fitting in one page, so the figures
in `b3-queries.txt` are the charges of those queries; at load they should be read per page,
from the response object, not from shared state.

*Out of scope: authentication on the API.* The API answers anyone who can reach the public
IP and trusts the `customerId` it is given. That is acceptable for a lab with synthetic data,
not for real customers: in production it would sit behind Entra ID (API Management or the
Container Apps built-in auth), take the customer from the caller's token instead of the query
string, and have no public IP of its own.

## Part B — The AI step

The worker asks a **gpt-5.4-mini** deployment (Azure OpenAI in Azure AI Foundry, *Data Zone
Standard*, EU data zone) to classify each ticket into a category, a priority and a
sentiment, and to summarise it in one sentence. The request uses JSON mode, and
`app/ai.py` checks the reply against the schema before anything is written.

The model choice was not free. `gpt-4o-mini`, the obvious small model, refused new
deployments (`ServiceModelDeprecating`), and the subscription has no quota for
`gpt-5.4-nano`. `gpt-5.4-mini` on Data Zone Standard is GA, has quota, and keeps
processing inside the EU, which suits customer-support text. It is a reasoning model, so
the call sets `reasoning_effort=low` and a completion budget large enough to cover the
hidden reasoning tokens.

The account uses a custom subdomain, which Entra authentication needs, and is updated to
`disableLocalAuth=true`. The identity holds *Cognitive Services OpenAI User*, which can
call deployments but not change them.

### What makes it different from the database, and what the pipeline does about it

**Latency.** The first measured call took 2,119 ms (`evidence/b2-processing.txt`). A point read on Cosmos DB costs about
1 RU and returns in milliseconds, so the AI call is hundreds of times slower. It therefore
never sits on a request path. The query API only reads what the worker stored, and a
ticket is written to Cosmos DB, with `ai.status = "pending"`, *before* the AI call. Ingestion
and querying keep working whatever the AI service is doing.

**Rate limits.** The deployment is deliberately tiny: 3 capacity units, which Azure turned
into **3 requests and 3,000 tokens per minute**. Uploading eight tickets at once exceeds that
within seconds. A 429 carries a `Retry-After` (or `retry-after-ms`) header, and `app/ai.py`
waits exactly that long, plus jitter so that several workers do not retry in lockstep, before
trying again. The SDK's own retries are switched off (`max_retries=0`) so that every 429 is
visible in the logs rather than hidden. The evidence shows this happening.

**Failure.** Timeouts (30 s cap per call), connection errors and 5xx are retried with
exponential backoff. A reply that is not valid JSON or falls outside the schema is retried
too. A 400, such as a content-filter refusal or an over-long prompt, is *not* retried,
because it would fail identically. After five attempts the ticket is left `pending` with
the error recorded. `retry_pending()` gives it another pass at the end of the same poll and at
every poll after that, and after three passes it is marked `failed`, so a ticket the service
will never accept stops costing calls. Nothing is lost:
the structured fields are already in the database, and the original file is in `processed`.

**Idempotency.** Everything is keyed on `ticketId`: Cosmos upserts, and a blob is written to
its destination (downloaded and uploaded again) before it is deleted from `incoming`. If the container dies halfway, the next
poll processes the same blob again. A ticket already enriched is not sent to the AI service
a second time.

## Evidence

All captured on 14 December 2026 from the deployment in `swedencentral`.

| File | Shows |
|:--|:--|
| [`evidence/a0-deployment.txt`](evidence/a0-deployment.txt) | Every resource; key auth off on Storage, Cosmos DB and Azure OpenAI (and a key-based call refused); partition key and indexing policy; the deployment's 3 RPM / 3,000 TPM limits; the Cosmos DB data-plane role assignments. The Azure RBAC assignments (storage, OpenAI, registry) are scoped to single resources, so the resource-group listing captured there came back empty; the file explains this, and they are shown working instead (image pulled, blobs written, model called, all with key auth off) |
| [`evidence/b1-ingest.txt`](evidence/b1-ingest.txt) | Ten files (eight tickets, two invalid) uploaded at once with Entra auth; T-1009 was held back for the failure test |
| [`evidence/b2-processing.txt`](evidence/b2-processing.txt) | Worker log: each ticket stored (9.71 RU), then enriched; four **429s waited out** for 16–19 s as `Retry-After` said; two files rejected to `poison` with the reason in metadata; the three containers afterwards |
| [`evidence/b3-queries.txt`](evidence/b3-queries.txt) | The query API from ACI: by customer (2.89 RU), point read (1.00 RU), by category (2.87 RU), and a point read without the partition key refused |
| [`evidence/b4-ai-failure.txt`](evidence/b4-ai-failure.txt) | **AI failure and recovery**: with `AI_TIMEOUT=0.05` (a 50 ms timeout, set by re-running the `az container create` of `infra/deploy.sh` with that variable added) every call fails; the ticket is stored and queryable anyway, marked `pending`; once the timeout is restored the retry pass enriches it |
| [`evidence/c1-cleanup.txt`](evidence/c1-cleanup.txt) | Resource group deleted, the soft-deleted Azure OpenAI account purged, and no `cc-a4` resource left in the subscription |
| [`evidence/c2-quota.txt`](evidence/c2-quota.txt) | The subscription's quota for `gpt-5.4-mini` on Data Zone Standard: 200 units, the ceiling used in Part C.2 (read after clean-up) |

In the evidence files, lines starting with `#` are my annotations; everything else is the
captured output.

**Code changed after the evidence run** (commit `f8df1d6`); the evidence was captured with
the code before these changes:
- `app/ai.py`: a reply with no content (`None`) is treated as malformed output and retried,
  instead of raising a `TypeError` that escaped the retry loop; and the log line of the last
  attempt says "giving up for this pass" instead of announcing a back-off that never happens
  (the "backing off 32.3s" lines in `b4-ai-failure.txt` are from before this change).
- `app/pipeline.py`: any unexpected error in the AI step counts as a failed pass, so it ends
  in `failed` after three passes instead of retrying the blob on every poll; and a re-delivered
  blob keeps the stored pass count instead of resetting it.
- `app/api.py`: the category query orders by `category ASC, createdAt DESC` to match the
  composite index (the run in `b3-queries.txt` used `ORDER BY createdAt DESC`); a non-numeric
  `limit` returns 400 instead of 500; and results stop at `limit` instead of reading every page.

Measured: AI latency across the nine enriched tickets **median 871 ms**, maximum 2,119 ms
(`b2` and `b4`). Tokens, for the six tickets whose full record appears in `b3` and `b4`:
**≈ 199 per ticket** on average (185–210). The first Cosmos write of a ticket was charged
**9.71 RU** every time. The second write, with the enrichment, was not logged; with `summary`
excluded from the index it should cost about the same or slightly more, and the existence check
before the first write is a point read of about 1 RU. So ingesting a ticket costs **≈ 21 RU**,
an estimate built on one measured write.

## Part C — Design for scale

The assumptions behind the arithmetic:

- An item is about **2 KB** once enriched, so 500 GB is about **250 million tickets**.
- The 50,000 queries a second split as **70 % customer history** (35,000/s), **25 % point
  reads** (12,500/s) and **5 % category dashboards** (2,500/s), the mix a support portal
  with an agent console would have.
- Costs per query come from `evidence/b3-queries.txt`, scaled to the larger items: a
  history page of about ten items **≈ 5 RU** (2.89 RU measured for three), a point read of
  a 2 KB item **≈ 2 RU** (1.00 RU measured for items under 1 KB), and a fan-out query paying
  **≈ 2.9 RU per physical partition** it touches, even an empty one (2.87 RU measured on one).
- New tickets arrive, on top of those queries, at 1 % of their rate: **500 a second**, at
  ≈ 21 RU each (see Evidence).
- Cosmos DB limits: a physical partition holds at most **50 GB** and serves at most
  **10,000 RU/s**; a logical partition (one key value) holds at most **20 GB**.

### 1. Partitioning

**Key: `/customerId`**, moving to the hierarchical key `[/customerId, /month]` at this size.

*Against the query patterns.* 95 % of the queries name a customer: the history list and
the point read. With `/customerId` each goes to one partition, and its cost depends on what
it returns, not on how big the container is:

- 35,000/s × 5 RU = **175,000 RU/s**
- 12,500/s × 2 RU = **25,000 RU/s**
- writes: 500/s × 21 RU ≈ **10,500 RU/s**

That is about 210,000 RU/s, so **21 physical partitions**. Storage alone needs only 10
(500 GB ÷ 50 GB), so throughput sets the size.

*The query this makes slow: "all `billing` tickets this week", by category.* It does not
name a customer, so it must ask every physical partition. Its latency is that of the slowest
partition, and its cost grows with the partition count, not with the result. At *P*
partitions, 2,500/s × 2.9 RU × *P* = 7,250 *P* RU/s. Every partition added to carry it brings
10,000 RU/s and consumes 7,250 of them again. Solving
10,000 *P* = 210,000 + 7,250 *P* gives ***P* ≈ 77 physical partitions, ≈ 770,000 RU/s**:
**5 % of the queries would use almost three quarters of the throughput** (7,250 × 77 ≈
558,000 RU/s), and the container would be 3.7 times larger than everything else needs. Above
3,450 category queries/s (10,000 ÷ 2.9) no number of partitions could serve them at all. At
the list price for provisioned throughput of roughly USD 0.008 per 100 RU/s per hour (730
hours a month), that is the difference between about **USD 12,300 and USD 45,000 a month**.
Autoscale, suggested below for the daily cycle, costs 1.5 times that rate on each hour's
peak: up to about USD 18,400 and USD 67,500 if the peak held all month. It only pays off
if the average hour runs below two thirds of the peak.

The fix is not a different key for the main container, because that would make the 95 %
fan out instead. It is a small second container for the dashboard, kept up to date from the
first one's change feed, with a **synthetic key `category#day`** (for example
`billing#2026-12-14`). `/category` alone would not work: five values for 500 GB is about
100 GB per key, five times the 20 GB logical-partition limit, and all writes of a category
would land on one key. Per day, a key holds one category's tickets for 24 hours, far below
20 GB at this volume, and "all `billing` tickets this week" reads seven keys instead of
every partition. The price is a few seconds of staleness and a second write per ticket.

*Why not `ticketId`?* It is unique and spreads perfectly, but then every customer history
becomes the fan-out: 35,000/s × 2.9 RU × *P*, which no partition count can carry.

*Hot keys.* A single customer cannot exceed 20 GB (10 million tickets at 2 KB) or one
physical partition's 10,000 RU/s (≈ 2,000 history queries/s at 5 RU). One large B2B client
with 4 % of 250 million tickets would hit the first limit. The hierarchical key
`[/customerId, /month]` lifts both. A customer's data can then span partitions, while a query
that names the customer and a month range still goes only to that customer's partitions.
Two costs come with it. A container's partition key cannot be changed in place, so the move
means a new container and a migration (a copy job or a change-feed copy) while both are
live. And a point read then needs the full key, customer *and* month: the API's
`GET /tickets/<id>` would have to take the month, or the ticket id would have to carry it.

*Not serverless any more.* Serverless suits today's few tickets a minute. At hundreds of
thousands of RU/s the container needs provisioned throughput, with autoscale for the daily
cycle.

### 2. The bottleneck

What each component can absorb, per ticket ingested (measured figures from the evidence):

| Component | Limit | Cost per ticket | Tickets per second |
|:--|:--|:--|--:|
| **Azure OpenAI, this deployment** | **3 requests/min**, 3,000 tokens/min (`a0`) | 1 request, ≈ 199 tokens | **0.05** (RPM binds: 3/min; TPM would allow 15/min) |
| Azure OpenAI at this subscription's quota ceiling for the model | 200 units (`c2-quota.txt`) = 200 requests/min, 200,000 tokens/min | same | 3.3 |
| One worker (sequential) | median 871 ms AI call + ~0.1 s storage and database | — | ≈ 1 |
| Cosmos DB, per physical partition (provisioned) | 10,000 RU/s | ≈ 21 RU (a point read and two writes) | ≈ 475 |
| Blob Storage account | ≈ 20,000 requests/s | ≈ 6 requests (upload, list, get, get again to move it, put, delete) | ≈ 3,300 |

**Today the AI deployment saturates first, at 3 requests a minute.** The evidence shows the
ceiling: from the fifth ticket of the batch onwards, every call met a 429 and waited 16–19
seconds. Raise the deployment to the subscription's whole quota for this model and the
order changes: **the single sequential worker binds next, at about one ticket a second**,
because it waits for each AI call before starting the next. Running three or four workers
in parallel lifts that, and then **the AI quota binds for good, at 200 requests a minute,
3.3 tickets a second**: about 140 times below what one Cosmos partition can write. At
500 new tickets a second, enrichment would need 30,000 requests a minute, 150 times the
quota.

The read side never reaches the AI service. Its limits are the RU budget computed in C.1
and the API process itself, which today shares one container with the worker:

| Component | Limit | Queries per second |
|:--|:--|--:|
| Query API, one instance (waitress, 8 threads) | 8 requests in flight × ≈ 10 ms per Cosmos round trip; an estimate, not measured | ≈ 800 per instance |

50,000 queries a second would need **about 63 instances** at that rate, more once Python's
own overhead is counted. So the API has to move out of the worker's container group into its
own service that scales on request count (Container Apps or App Service), while the worker
scales on backlog: the two have nothing in common at scale but the database.

### 3. A pattern that helps: an event-driven queue

Today the worker *polls*: it lists `incoming` every ten seconds and works through it in a
single thread. The change is Event Grid's `BlobCreated` event feeding a Storage queue, with
workers in Container Apps scaled on queue length.

*What it fixes, here.*

- **The burst meets the AI limit without losing anything.** Ten thousand tickets uploaded
  in a minute become ten thousand messages. Workers drain them at whatever rate the
  deployment allows, and a 429 just leaves a message in the queue for later. This is load
  levelling.
- **Polling goes away.** No list call every ten seconds, which costs requests and grows with
  the backlog, and no up-to-ten-second delay before work starts.
- **Retries come from the platform.** The visibility timeout and dequeue count give retries,
  and a poison queue takes failures, replacing the `passes` counter I wrote myself. The
  visibility timeout has to be longer than one ticket's worst case (five attempts with
  back-off, up to about three minutes here: five 30-second timeouts plus about 30 seconds
  of back-off), or the message reappears while
  it is still being worked on and a second worker pays for the same AI call.
- **Scaling out stops being unsafe.** The queue hands each message to one worker at a time,
  so two pollers no longer process the same blob.

*What it costs.*

- **Latency.** The queue does not create capacity; it only smooths. At the 200-a-minute
  ceiling, that 10,000-ticket burst still takes **50 minutes** to enrich, and the last ticket
  waits all of it. Today a ticket is enriched within seconds of arriving whenever the system
  is idle.
- **Consistency.** Delivery is at-least-once, so a ticket can be processed twice. My upserts
  keyed on `ticketId`, and the "already enriched" check, make a duplicate harmless to the
  data. Two workers racing on the same message can still both pay for an AI call, about 200
  tokens each time.
- **Complexity.** There is an Event Grid subscription, a queue and a poison queue to
  provision, permission and monitor. To stay keyless, Event Grid delivers with its system
  topic's managed identity (*Storage Queue Data Message Sender* on the queue) and the workers'
  identity gets *Storage Queue Data Message Processor*. A poison queue nobody watches is
  silent data loss. Ordering is not guaranteed either.
- **Money.** Small next to the tokens: queue operations and events cost fractions of a cent
  per thousand. The more expensive part is the worker instances that scaling now makes
  possible.

### 4. Placement: does anything belong at the edge?

**No.** Session 2 placed a task by its latency budget (cloud 20–100 ms, fog 5–20 ms, edge
under 5 ms) and gave two different reasons to move it to the edge:

- **latency**: a deadline shorter than the round trip to a region, like stopping a turbine
  within milliseconds;
- **bandwidth**: data too large, or too costly, to ship.

A third reason often given is the need to keep working disconnected. None of the three holds
here:

- **Deadline.** Tickets are written by people and answered in minutes or hours. The round
  trip from Spain to `swedencentral` is tens of milliseconds, invisible next to the median
  871 ms AI call.
- **Data size.** A ticket is about 1 KB, so there is nothing to reduce before sending.
- **Disconnection.** Nothing needs to work offline, and the model only exists in the region.

Data location is the one constraint that looks as if it calls for the edge. It is met in
the region instead: everything runs in an EU region, and the model runs on Data Zone
Standard, which keeps processing inside the EU. Edge devices would add hardware to patch
and keep in sync for no gain. The nearest thing to the edge that could make sense is a CDN
for the static files of a customer portal. The API responses themselves are private to each
customer and change when a ticket is enriched, so caching them at the edge would get few
hits and would risk showing one customer another's data.

## AI use

I used Claude (Anthropic) as an assistant throughout this assignment: to write and review
the pipeline code and the `az` deployment script, to run the deployment and the tests on
my machine and in my Azure subscription, and to draft this README from that output. Every
number quoted as measured here comes from the runs captured in `evidence/`; the scale
figures in Part C are calculations, and their inputs are stated next to them.

## Sources

- Assignment brief: `fjsuarez/cloud-computing-labs`, `assignment-4/`; Sessions 2, 6, 12
  and 13 slides.
- Azure documentation: Cosmos DB for NoSQL (partitioning and partition keys, request units,
  serverless, service quotas, role-based access control with Entra ID, indexing policies);
  Blob Storage (access tiers, lifecycle management, disallowing Shared Key authorization);
  Azure OpenAI in Azure AI Foundry (quotas and limits, managing quota, keyless
  authentication with Entra ID, JSON mode); Azure Container Instances (managed identity).
- OpenAI Python SDK documentation (`AzureOpenAI`, error types, retries).
