"""Ingest -> extract -> store -> enrich.

A ticket is a JSON file dropped into the `incoming` blob container. For each one the worker:
1. parses and validates it (bad files go to `poison`, with the reason in blob metadata);
2. upserts the structured fields into Cosmos DB straight away, with ai.status "pending";
3. calls the AI service and, if that works, updates the same item with the enrichment;
4. moves the blob from `incoming` to `processed`.

Steps 2 and 3 are separate on purpose: the database write never waits on, or is lost to,
the AI service. Tickets the AI step could not enrich stay "pending" and are retried on a
later pass, up to AI_MAX_PASSES, then marked "failed" so they stop costing calls.

Everything is idempotent per ticketId (upsert, write-then-delete), so a crash halfway
through just means the same blob is processed again on the next poll.
"""
import json
import logging
import time
from datetime import datetime, timezone

from azure.core.exceptions import ResourceNotFoundError
from azure.cosmos import CosmosClient
from azure.identity import DefaultAzureCredential
from azure.storage.blob import BlobServiceClient

from . import ai, config

log = logging.getLogger("pipeline")

REQUIRED = ("ticketId", "customerId", "createdAt", "channel", "subject", "body")

_credential = DefaultAzureCredential()
blobs = BlobServiceClient(config.STORAGE_ACCOUNT_URL, credential=_credential)
_cosmos = CosmosClient(config.COSMOS_ENDPOINT, credential=_credential)
tickets = _cosmos.get_database_client(config.COSMOS_DATABASE).get_container_client(
    config.COSMOS_CONTAINER)


def now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def last_charge() -> float:
    """Request units charged by the last Cosmos call on this container."""
    headers = tickets.client_connection.last_response_headers or {}
    return float(headers.get("x-ms-request-charge", 0))


def parse(raw: bytes, blob_name: str) -> dict:
    data = json.loads(raw)
    missing = [k for k in REQUIRED if not data.get(k)]
    if missing:
        raise ValueError(f"missing fields: {', '.join(missing)}")
    datetime.fromisoformat(data["createdAt"].replace("Z", "+00:00"))  # must be a real date
    return {
        "id": str(data["ticketId"]),
        "customerId": str(data["customerId"]),            # partition key
        "createdAt": data["createdAt"],
        "month": data["createdAt"][:7],                   # for month-range queries
        "channel": data["channel"],
        "subject": data["subject"],
        "body": data["body"],
        "sourceBlob": f"{config.INCOMING}/{blob_name}",
        "ingestedAt": now(),
        "ai": {"status": "pending", "passes": 0},
    }


def _move(name: str, src: str, dst: str, metadata: dict | None = None) -> None:
    source = blobs.get_blob_client(src, name)
    target = blobs.get_blob_client(dst, name)
    target.upload_blob(source.download_blob().readall(), overwrite=True, metadata=metadata)
    source.delete_blob()


def enrich_item(item: dict) -> dict:
    item["ai"]["passes"] = item["ai"].get("passes", 0) + 1
    try:
        result = ai.enrich(item["subject"], item["body"])
        item.update(category=result.pop("category"), sentiment=result.pop("sentiment"),
                    priority=result.pop("priority"), summary=result.pop("summary"))
        item["ai"].update(status="done", enrichedAt=now(), error=None, **result)
        log.info("ticket %s enriched: %s/%s/%s in %d ms (%d attempt(s))", item["id"],
                 item["category"], item["priority"], item["sentiment"],
                 result["latencyMs"], result["attempts"])
    except Exception as err:   # AIUnavailable, or anything unexpected: count it as a failed pass
        if not isinstance(err, ai.AIUnavailable):
            log.exception("ticket %s: unexpected error in the AI step", item["id"])
            err = f"{type(err).__name__}: {err}"
        final = item["ai"]["passes"] >= config.AI_MAX_PASSES
        item["ai"].update(status="failed" if final else "pending", error=str(err),
                          lastTriedAt=now())
        log.error("ticket %s not enriched (pass %d/%d): %s", item["id"], item["ai"]["passes"],
                  config.AI_MAX_PASSES, err)
    tickets.upsert_item(item)
    return item


def process_blob(name: str) -> None:
    raw = blobs.get_blob_client(config.INCOMING, name).download_blob().readall()
    try:
        item = parse(raw, name)
    except (ValueError, KeyError, TypeError, AttributeError) as err:   # JSONDecodeError is a ValueError
        log.error("blob %s rejected to %s: %s", name, config.POISON, err)
        _move(name, config.INCOMING, config.POISON, {"error": str(err)[:250]})
        return
    try:
        existing = tickets.read_item(item["id"], partition_key=item["customerId"])
        if existing.get("ai", {}).get("status") == "done":
            item = existing           # already enriched: a re-delivered blob costs no AI call
        elif existing.get("ai"):
            item["ai"] = existing["ai"]   # keep the pass count, so a re-delivered blob cannot reset it
    except ResourceNotFoundError:
        pass
    tickets.upsert_item(item)
    log.info("ticket %s stored for customer %s (%.2f RU)", item["id"], item["customerId"],
             last_charge())
    if item["ai"]["status"] != "done":
        enrich_item(item)
    _move(name, config.INCOMING, config.PROCESSED)


def retry_pending() -> int:
    """Second chance for tickets the AI step could not enrich earlier."""
    pending = list(tickets.query_items(
        "SELECT * FROM t WHERE t.ai.status = 'pending' AND t.ai.passes > 0",
        enable_cross_partition_query=True))
    for item in pending:
        enrich_item(item)
    return len(pending)


def run_once() -> int:
    names = [b.name for b in blobs.get_container_client(config.INCOMING).list_blobs()]
    for name in names:
        try:
            process_blob(name)
        except Exception:                                       # keep the worker alive
            log.exception("blob %s failed, will retry on the next poll", name)
    retried = retry_pending()
    return len(names) + retried


def worker_loop(stop) -> None:
    log.info("worker polling %s every %.0fs", config.INCOMING, config.POLL_SECONDS)
    while not stop.is_set():
        try:
            run_once()
        except Exception:
            log.exception("poll failed")
        stop.wait(config.POLL_SECONDS)
