"""Dashboard server: every 2 seconds read PostgreSQL and push the result
to every open browser over a WebSocket."""
import asyncio
import json
import os
from contextlib import asynccontextmanager
from datetime import datetime, timezone

import psycopg2
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse

DB = dict(
    port=int(os.getenv("DB_PORT", "5432")),
    host=os.getenv("DB_HOST", "localhost"),
    dbname=os.getenv("DB_NAME", "sitepulse"),
    user=os.getenv("DB_USER", "sitepulse"),
    password=os.getenv("DB_PASSWORD", "sitepulse"),
)
clients = set()      # open browser connections
last_status = {}     # to notice when a site changes status
alerts = []          # newest first
latest_json = ""     # last snapshot, sent to browsers that just connected


def build_snapshot():
    db = psycopg2.connect(**DB)
    with db, db.cursor() as cur:
        cur.execute(
            "SELECT website, last_status, last_response_ms, last_checked_at, total_checks, avg_response_ms, uptime_1h "
            "FROM website_stats ORDER BY website"
        )
        rows = cur.fetchall()
    db.close()

    sites = []
    for website, status, ms, checked_at, total, avg, uptime in rows:
        sites.append({
            "website": website, "status": status, "response_ms": ms,
            "checked_at": checked_at.isoformat() if checked_at else None,
            "total": total, "avg": avg, "uptime_1h": float(uptime or 0),
        })
        old = last_status.get(website)
        if old != status:  # status changed -> alert
            if status != "UP":
                alerts.insert(0, {"time": datetime.now(timezone.utc).isoformat(), "text": f"{website} is {status}", "level": status})
            elif old is not None:
                alerts.insert(0, {"time": datetime.now(timezone.utc).isoformat(), "text": f"{website} is back UP", "level": "UP"})
            last_status[website] = status
    del alerts[20:]  # keep the last 20 alerts

    averages = [s["avg"] for s in sites if s["avg"] is not None]
    cards = {
        "up": sum(s["status"] == "UP" for s in sites),
        "down": sum(s["status"] == "DOWN" for s in sites),
        "avg_ms": round(sum(averages) / len(averages)) if averages else 0,
        "total_checks": sum(s["total"] for s in sites),
    }
    return {"cards": cards, "sites": sites, "alerts": alerts}


async def broadcaster():
    global latest_json
    while True:
        try:
            latest_json = json.dumps(await asyncio.to_thread(build_snapshot))
            for ws in list(clients):
                try:
                    await ws.send_text(latest_json)
                except Exception:
                    clients.discard(ws)
        except Exception as e:
            print("snapshot failed:", e, flush=True)
        await asyncio.sleep(2)


@asynccontextmanager
async def lifespan(app):
    task = asyncio.create_task(broadcaster())
    yield
    task.cancel()


app = FastAPI(lifespan=lifespan)


@app.get("/")
def home():
    return FileResponse(os.path.join(os.path.dirname(__file__), "static", "index.html"))


@app.websocket("/ws")
async def live(ws: WebSocket):
    await ws.accept()
    clients.add(ws)
    if latest_json:
        await ws.send_text(latest_json)
    try:
        while True:
            await ws.receive_text()  # we only wait here until the browser leaves
    except WebSocketDisconnect:
        clients.discard(ws)
