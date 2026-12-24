"""Ingestor: every INTERVAL seconds, ping every website in the CSV
and send ONE batch of results to RabbitMQ."""
import csv
import json
import os
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

import pika
import requests
from prometheus_client import CollectorRegistry, Gauge, push_to_gateway

RABBIT_HOST = os.getenv("RABBIT_HOST", "localhost")
PUSHGATEWAY = os.getenv("PUSHGATEWAY", "localhost:9091")
CSV_PATH = os.getenv("CSV_PATH", "inbox/websites.csv")
INTERVAL = int(os.getenv("INTERVAL", "60"))
QUEUE = "checks"


def ping(row):
    """Send a real HTTP GET and measure how long the website takes to answer."""
    check = {
        "website": row["website"],
        "url": row["url"],
        "checked_at": datetime.now(timezone.utc).isoformat(),
        "response_ms": None,
        "error": None,
    }
    start = time.time()
    try:
        reply = requests.get(row["url"], timeout=5)
        check["response_ms"] = int((time.time() - start) * 1000)
        if reply.status_code >= 400:
            check["error"] = f"HTTP {reply.status_code}"
    except requests.RequestException as e:
        check["error"] = type(e).__name__  # timeout, connection error, ...
    return check


def build_batch():
    """Read the CSV inbox and ping all websites at the same time."""
    with open(CSV_PATH, newline="") as f:
        rows = list(csv.DictReader(f))
    with ThreadPoolExecutor(10) as pool:
        checks = list(pool.map(ping, rows))
    return {"batch_id": str(uuid.uuid4()), "source": "csv", "checks": checks}


def publish(body):
    """Put one message in the queue. `body` is a dict (or a raw string)."""
    if not isinstance(body, str):
        body = json.dumps(body)
    conn = pika.BlockingConnection(pika.ConnectionParameters(RABBIT_HOST))
    channel = conn.channel()
    channel.queue_declare(queue=QUEUE, durable=True)
    channel.basic_publish(
        exchange="",
        routing_key=QUEUE,
        body=body,
        properties=pika.BasicProperties(delivery_mode=2),  # survive a restart
    )
    conn.close()


def push_metrics(count, seconds):
    """The ingestor lives only a few seconds, so Prometheus cannot scrape it.
    It pushes its numbers to the Pushgateway instead."""
    registry = CollectorRegistry()
    Gauge("ingestor_last_batch_checks", "Checks in the last batch", registry=registry).set(count)
    Gauge("ingestor_last_run_seconds", "Duration of the last run", registry=registry).set(seconds)
    Gauge("ingestor_last_run_timestamp", "Unix time of the last run", registry=registry).set(time.time())
    try:
        push_to_gateway(PUSHGATEWAY, job="ingestor", registry=registry)
    except Exception as e:
        print("Pushgateway not reachable:", e)


def main():
    while True:  # "cron": one run every INTERVAL seconds
        started = time.time()
        try:
            batch = build_batch()
            publish(batch)
            push_metrics(len(batch["checks"]), time.time() - started)
            print(f"sent batch {batch['batch_id']} with {len(batch['checks'])} checks", flush=True)
        except Exception as e:
            print("run failed:", e, flush=True)
        time.sleep(max(0, INTERVAL - (time.time() - started)))


if __name__ == "__main__":
    main()
