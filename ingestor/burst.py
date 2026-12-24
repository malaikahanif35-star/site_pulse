"""Helper for the viva demos. Run inside the ingestor container:

  python burst.py 30       send 30 batches at once   -> scaling / fault tolerance
  python burst.py dup      send the SAME batch twice -> idempotency (row count must not grow)
  python burst.py invalid  one good + one bad record -> validation drops the bad one
  python burst.py bad      send a broken message     -> retries, then Dead-Letter Queue
"""
import sys
import uuid
from datetime import datetime, timedelta

from ingestor import build_batch, publish

mode = sys.argv[1] if len(sys.argv) > 1 else "30"

if mode == "dup":
    batch = {
        "batch_id": "dup-demo",
        "source": "demo",
        "checks": [{"website": "dup-demo", "url": "http://dup.example", "checked_at": "2026-01-01T00:00:00+00:00", "response_ms": 100, "error": None}],
    }
    publish(batch)
    publish(batch)  # exact same batch again
    print("sent the same batch twice")

elif mode == "invalid":
    good = {"website": "valid-demo", "url": "http://ok.example", "checked_at": "2026-01-01T00:00:00+00:00", "response_ms": 50, "error": None}
    bad = {"website": "invalid-demo", "checked_at": "2026-01-01T00:00:00+00:00", "response_ms": 50}  # no url
    publish({"batch_id": str(uuid.uuid4()), "source": "demo", "checks": [good, bad]})
    print("sent 1 good + 1 invalid record")

elif mode == "bad":
    publish("this is not json")
    print("sent a broken message")

else:  # a number: send that many batches
    base = build_batch()  # ping once, then reuse the results with different times
    for i in range(int(mode)):
        checks = [
            dict(c, checked_at=(datetime.fromisoformat(c["checked_at"]) - timedelta(seconds=i + 1)).isoformat())
            for c in base["checks"]
        ]
        publish({"batch_id": str(uuid.uuid4()), "source": "burst", "checks": checks})
    print(f"sent {mode} batches")
