"""Worker: take a batch from RabbitMQ, clean it, save it in PostgreSQL."""
import json
import os
import threading
import time
from datetime import datetime

import pika
import psycopg2
from prometheus_client import Counter, Gauge, Histogram, start_http_server
from pydantic import BaseModel, Field, ValidationError

RABBIT_HOST = os.getenv("RABBIT_HOST", "localhost")
DB = dict(
    port=int(os.getenv("DB_PORT", "5432")),
    host=os.getenv("DB_HOST", "localhost"),
    dbname=os.getenv("DB_NAME", "sitepulse"),
    user=os.getenv("DB_USER", "sitepulse"),
    password=os.getenv("DB_PASSWORD", "sitepulse"),
)
QUEUE, DLQ, MAX_RETRIES = "checks", "checks_dlq", 3
DELAY = float(os.getenv("PROCESS_DELAY", "2"))  # fake "work" time so demos are visible

# Metrics (Prometheus scrapes these on port 8000)
BATCHES = Counter("batches_processed_total", "Batches saved")
DLQ_COUNT = Counter("dlq_messages_total", "Messages sent to the dead-letter queue")
SECONDS = Histogram("processing_seconds", "Time to process one batch")
DEPTH = Gauge("queue_depth", "Messages waiting in the main queue")


# 1. VALIDATION: a record must have a website, a url and a real timestamp
class Check(BaseModel):
    website: str = Field(min_length=1)
    url: str = Field(min_length=1)
    checked_at: datetime
    response_ms: int | None = None
    error: str | None = None


# 2. STATUS NORMALIZATION: every check becomes UP, SLOW or DOWN
def get_status(check):
    if check.error or check.response_ms is None:
        return "DOWN"
    return "SLOW" if check.response_ms > 1000 else "UP"


# 3. ENRICHMENT: recompute the totals and uptime_1h of one website from its history
STATS_SQL = """
INSERT INTO website_stats (website, total_checks, up_count, down_count, avg_response_ms,
                           uptime_1h, last_status, last_response_ms, last_checked_at, updated_at)
SELECT website,
       COUNT(*),
       COUNT(*) FILTER (WHERE status = 'UP'),
       COUNT(*) FILTER (WHERE status = 'DOWN'),
       AVG(response_ms)::INT,
       COALESCE(100.0 * COUNT(*) FILTER (WHERE status <> 'DOWN' AND checked_at > now() - interval '1 hour')
                / NULLIF(COUNT(*) FILTER (WHERE checked_at > now() - interval '1 hour'), 0), 0),
       (ARRAY_AGG(status ORDER BY checked_at DESC))[1],
       (ARRAY_AGG(response_ms ORDER BY checked_at DESC))[1],
       MAX(checked_at),
       now()
FROM checks WHERE website = %s GROUP BY website
ON CONFLICT (website) DO UPDATE SET
       total_checks = EXCLUDED.total_checks, up_count = EXCLUDED.up_count,
       down_count = EXCLUDED.down_count, avg_response_ms = EXCLUDED.avg_response_ms,
       uptime_1h = EXCLUDED.uptime_1h, last_status = EXCLUDED.last_status,
       last_response_ms = EXCLUDED.last_response_ms, last_checked_at = EXCLUDED.last_checked_at,
       updated_at = EXCLUDED.updated_at
"""


def save_batch(msg):
    good = []
    for raw in msg["checks"]:
        try:
            good.append(Check(**raw))
        except (ValidationError, TypeError):
            pass  # bad record: drop it

    db = psycopg2.connect(**DB)
    try:
        with db, db.cursor() as cur:  # one transaction: all or nothing
            cur.execute(
                "INSERT INTO batches (batch_id, source, message_count, status) "
                "VALUES (%s, %s, %s, 'done') ON CONFLICT (batch_id) DO NOTHING",
                (msg["batch_id"], msg.get("source", "csv"), len(good)),
            )
            for c in good:
                status = get_status(c)
                # 4. DEDUPLICATION: same (website, checked_at) is ignored
                cur.execute(
                    "INSERT INTO checks (batch_id, website, url, checked_at, response_ms, status, is_slow, source) "
                    "VALUES (%s, %s, %s, %s, %s, %s, %s, %s) ON CONFLICT (website, checked_at) DO NOTHING",
                    (msg["batch_id"], c.website, c.url, c.checked_at, c.response_ms,
                     status, status == "SLOW", msg.get("source", "csv")),
                )
            for site in {c.website for c in good}:
                cur.execute(STATS_SQL, (site,))
    finally:
        db.close()


def on_message(channel, method, props, body):
    start = time.time()
    retries = (props.headers or {}).get("retries", 0)
    try:
        msg = json.loads(body)
        time.sleep(DELAY)
        save_batch(msg)
        BATCHES.inc()
    except Exception as e:
        print("failed:", repr(e), flush=True)
        # 5. DEAD-LETTER HANDLING: retry 3 times, then park the message in the DLQ
        if retries < MAX_RETRIES:
            channel.basic_publish("", QUEUE, body, pika.BasicProperties(delivery_mode=2, headers={"retries": retries + 1}))
        else:
            channel.basic_publish("", DLQ, body, pika.BasicProperties(delivery_mode=2))
            DLQ_COUNT.inc()
    # Acknowledge only at the end. If this worker dies before this line,
    # RabbitMQ gives the message to another worker (fault tolerance).
    channel.basic_ack(method.delivery_tag)
    SECONDS.observe(time.time() - start)


def connect_rabbit():
    while True:
        try:
            return pika.BlockingConnection(pika.ConnectionParameters(RABBIT_HOST, heartbeat=600))
        except pika.exceptions.AMQPConnectionError:
            print("waiting for RabbitMQ...", flush=True)
            time.sleep(3)


def watch_queue_depth():
    """Every 5 seconds ask RabbitMQ how many messages are waiting."""
    while True:
        try:
            channel = connect_rabbit().channel()
            while True:
                DEPTH.set(channel.queue_declare(queue=QUEUE, durable=True, passive=True).method.message_count)
                time.sleep(5)
        except Exception:
            time.sleep(5)


def main():
    start_http_server(8000)
    connection = connect_rabbit()
    channel = connection.channel()
    channel.queue_declare(queue=QUEUE, durable=True)
    channel.queue_declare(queue=DLQ, durable=True)
    channel.basic_qos(prefetch_count=1)  # one batch at a time per worker
    threading.Thread(target=watch_queue_depth, daemon=True).start()
    channel.basic_consume(queue=QUEUE, on_message_callback=on_message)
    print("worker ready", flush=True)
    channel.start_consuming()


if __name__ == "__main__":
    main()
