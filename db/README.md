# SitePulse - Live Website Health Monitoring Pipeline

Every minute the **ingestor** pings the websites listed in `inbox/websites.csv`, sends the results as one
batch to **RabbitMQ**, **workers** clean the batch and save it in **PostgreSQL**, and a **WebSocket dashboard**
shows the live status. **Prometheus + Pushgateway + Grafana** watch the health of the pipeline itself.

```
websites.csv -> Ingestor (every 60s) -> RabbitMQ -> Workers (x4) -> PostgreSQL -> Dashboard (WebSocket)
                     |                                  |
                 Pushgateway ----> Prometheus <---- worker metrics ----> Grafana
```

## Run

```
docker compose up --build
```

| What | Address |
|---|---|
| Live dashboard | http://localhost:8000 |
| Grafana (pipeline health) | http://localhost:3000  (admin / admin) |
| Prometheus + alerts | http://localhost:9090 , http://localhost:9090/alerts |
| RabbitMQ UI | http://localhost:15672  (guest / guest) |

Wait about 1 minute for the first batch. Add a website = add one row to `inbox/websites.csv` (restart not needed).

## Files

| File | Job |
|---|---|
| `inbox/websites.csv` | List of websites to monitor |
| `ingestor/ingestor.py` | Ping websites, build a batch, publish to RabbitMQ, push metrics |
| `ingestor/burst.py` | Demo helper (send many / duplicate / broken batches) |
| `worker/worker.py` | Validate, UP/SLOW/DOWN, uptime_1h, save, dedup, retry, dead-letter queue |
| `db/init.sql` | Tables: `batches`, `checks`, `website_stats` |
| `dashboard/app.py`, `static/index.html` | FastAPI WebSocket server and the live page |
| `prometheus/` | Scrape config and alert rules |
| `grafana/provisioning/` | Grafana data source and dashboard, loaded automatically |
| `docker-compose.yml` | Starts everything |

Status rule: request failed / timed out / HTTP 400+ = **DOWN**, slower than 1000 ms = **SLOW**, otherwise **UP**.

## Viva demos

| Quality | Commands |
|---|---|
| **Scaling** | `docker compose up --scale worker=4` (4 is already the default), then `docker compose run --rm ingestor python burst.py 30` and watch *Batches per minute* in Grafana |
| **Fault tolerance** | Send 30 batches, run `docker compose ps`, then `docker kill <one worker name>`. Its batch goes back to the queue and another worker finishes it |
| **Idempotency** | `docker compose exec postgres psql -U sitepulse -c "SELECT COUNT(*) FROM checks"`, run `burst.py dup` twice, count again after the second run: no new rows |
| **Decoupling** | Send 30 batches, then `docker compose stop ingestor`. Workers keep draining the queue |
| **Observability** | Open Prometheus and Grafana: the dashboard is already there (provisioned from files) |
| **Live DOWN alert** | `docker compose stop test-site` and watch the dashboard turn red. `docker compose start test-site` brings it back |
| **Dead-letter queue** | `docker compose run --rm ingestor python burst.py bad`, then look at queue `checks_dlq` in the RabbitMQ UI |
| **Validation** | `docker compose run --rm ingestor python burst.py invalid` (the record without a URL is dropped) |

`burst.py dup` and `burst.py invalid` add small demo rows named `dup-demo` / `valid-demo` to the dashboard.

## Notes

- Workers wait 2 seconds per batch (`PROCESS_DELAY`) so that scaling and crashes are easy to see.
- Alerts (`WorkerDown`, `QueueBacklog`, `DeadLetterGrowing`) are defined in `prometheus/rules.yml`.
- Stop everything: `docker compose down` (add `-v` to also delete the database).
