"""Query API. It only reads Cosmos DB: the AI service is never on a request path.

GET /tickets?customerId=C001            single-partition query (the cheap, common one)
GET /tickets/<id>?customerId=C001       point read
GET /tickets?category=billing           cross-partition query (the one the key makes slow)
GET /stats                              counts by AI status
GET /healthz
Every response reports the request units Cosmos charged, so the cost of each query shape
is visible, not asserted.
"""
import logging
import threading
from itertools import islice

from azure.core.exceptions import ResourceNotFoundError
from flask import Flask, jsonify, request

from . import config, pipeline

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
logging.getLogger("azure").setLevel(logging.WARNING)
logging.getLogger("httpx").setLevel(logging.WARNING)

app = Flask(__name__)
FIELDS = ("id", "customerId", "createdAt", "channel", "subject", "category", "priority",
          "sentiment", "summary", "ai")


def slim(item: dict) -> dict:
    return {k: item.get(k) for k in FIELDS}


@app.get("/healthz")
def healthz():
    return jsonify(status="ok")


@app.get("/tickets")
def list_tickets():
    customer = request.args.get("customerId")
    category = request.args.get("category")
    try:
        limit = max(1, min(int(request.args.get("limit", 50)), 200))
    except ValueError:
        return jsonify(error="limit must be an integer"), 400
    if customer:
        query = "SELECT * FROM t WHERE t.customerId = @c ORDER BY t.createdAt DESC"
        params = [{"name": "@c", "value": customer}]
        if category:
            query = query.replace("ORDER BY", "AND t.category = @k ORDER BY")
            params.append({"name": "@k", "value": category})
        items = list(islice(pipeline.tickets.query_items(
            query, parameters=params, partition_key=customer, max_item_count=limit), limit))
        cross = False
    elif category:
        # ORDER BY both paths, so the query is served by the composite index
        # (category ASC, createdAt DESC) in infra/indexing.json; category is fixed by the filter.
        query = ("SELECT * FROM t WHERE t.category = @k "
                 "ORDER BY t.category ASC, t.createdAt DESC")
        items = list(islice(pipeline.tickets.query_items(
            query, parameters=[{"name": "@k", "value": category}],
            enable_cross_partition_query=True, max_item_count=limit), limit))
        cross = True
    else:
        return jsonify(error="give customerId and/or category"), 400
    # requestCharge is read from the client's last response headers: the charge of the last
    # page fetched, and with several waitress threads it can belong to a concurrent request.
    return jsonify(count=len(items), crossPartition=cross,
                   requestCharge=pipeline.last_charge(), items=[slim(i) for i in items])


@app.get("/tickets/<ticket_id>")
def get_ticket(ticket_id):
    customer = request.args.get("customerId")
    if not customer:
        return jsonify(error="customerId is required: it is the partition key"), 400
    try:
        item = pipeline.tickets.read_item(ticket_id, partition_key=customer)
    except ResourceNotFoundError:
        return jsonify(error="not found"), 404
    return jsonify(requestCharge=pipeline.last_charge(), item=slim(item))


@app.get("/stats")
def stats():
    # The Python SDK cannot run a cross-partition GROUP BY, so one COUNT per status.
    counts = {}
    for status in ("pending", "done", "failed"):
        counts[status] = next(iter(pipeline.tickets.query_items(
            "SELECT VALUE COUNT(1) FROM t WHERE t.ai.status = @s",
            parameters=[{"name": "@s", "value": status}], enable_cross_partition_query=True)), 0)
    return jsonify(byStatus=counts)


def main():
    stop = threading.Event()
    threading.Thread(target=pipeline.worker_loop, args=(stop,), daemon=True).start()
    from waitress import serve
    serve(app, host="0.0.0.0", port=config.PORT, threads=8)


if __name__ == "__main__":
    main()
