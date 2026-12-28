# SitePulse

**Live website health monitoring pipeline.**
SitePulse checks a list of websites every 60 seconds, labels each one **UP**, **SLOW** or **DOWN**, and shows the results on a live dashboard with response times, uptime history and alerts. A second page and a Grafana board show the health of the pipeline itself.

> BS Artificial Intelligence, UET Lahore. Bonus project.

---

## Table of contents

1. [Features](#features)
2. [How it works](#how-it-works)
3. [Tech stack](#tech-stack)
4. [Project structure](#project-structure)
5. [Run it on GitHub Codespaces](#run-it-on-github-codespaces)
6. [Services and ports](#services-and-ports)
7. [Status rules and data handling](#status-rules-and-data-handling)
8. [Demo: fault tolerance, idempotency, live DOWN](#demo-fault-tolerance-idempotency-live-down)
9. [Screenshots](#screenshots)
10. [Troubleshooting](#troubleshooting)
11. [Team](#team)

---

## Features

- **Live website health:** status, response time (ms), uptime for the last hour and last checked time for every website.
- **Live updates without refresh:** the server pushes new data to the browser over a WebSocket.
- **Alerts:** a feed that shows when a site turns SLOW or DOWN.
- **Pipeline health page:** active workers, queue depth, batches per minute and dead-letter messages, with 10-minute graphs.
- **Fault tolerant:** four workers share the load, so the system keeps running if one stops.
- **Safe to re-run:** sending the same batch twice never creates duplicate rows.
- **Dead-letter queue:** a message that keeps failing is moved aside instead of blocking the pipeline.
- **Monitoring:** Prometheus and Grafana track the pipeline's own health.
- **One command to start:** everything runs with Docker Compose.

## How it works

```
websites CSV (inbox/)
        |
        v
   Ingestor  -- pings every website every 60 seconds, measures response time
        |
        v
    RabbitMQ  -- queue of check batches  --(3 failed retries)--> Dead-letter queue
        |
        v
  4 Workers   -- validate, label UP/SLOW/DOWN, calculate uptime, drop duplicates
        |
        v
  PostgreSQL  -- stores every check
        |
        v
Dashboard (FastAPI + WebSocket)  -->  Live website health / Pipeline health pages

Workers  -->  Pushgateway  -->  Prometheus  -->  Grafana
```

In short: the **ingestor collects**, **RabbitMQ carries**, the **workers clean and decide**, **PostgreSQL remembers**, and the **dashboard shows**. Prometheus and Grafana watch the pipeline itself.

## Tech stack

| Area | Tools |
|---|---|
| Language | Python |
| Messaging | RabbitMQ (`pika`) |
| Validation | Pydantic |
| Database | PostgreSQL (`psycopg2`) |
| Dashboard backend | FastAPI, Uvicorn, WebSocket |
| Dashboard frontend | HTML, CSS, JavaScript (inline SVG charts) |
| Monitoring | Prometheus, Pushgateway, Grafana |
| Packaging | Docker, Docker Compose |
| Development | GitHub Codespaces |

## Project structure

```
site_pulse/
|-- docker-compose.yml     # starts every service
|-- requirements.txt       # combined Python requirements
|-- inbox/                 # CSV list of websites to check
|-- worker/                # ingestor and worker code
|-- db/                    # PostgreSQL table setup (SQL)
|-- dashboard/
|   |-- app.py             # FastAPI app and WebSocket
|   `-- static/
|       |-- index.html     # Live website health page
|       `-- pipeline.html  # Pipeline health page
|-- prometheus/            # Prometheus configuration
|-- grafana/               # Grafana provisioning and dashboards
|-- docs/                  # screenshots and Postman collection
`-- README.md
```

## Run it on GitHub Codespaces

Docker is already installed in Codespaces, so there is nothing to set up on your own computer.

1. Open the repository on GitHub: `https://github.com/malaikahanif35-star/site_pulse`
2. Click the green **Code** button, open the **Codespaces** tab and choose **Create codespace on main**.
3. Wait a minute or two until VS Code opens in the browser.
4. Open the terminal (`Ctrl + ~`) and start everything:

   ```bash
   docker compose up --build
   ```

   The first build takes a few minutes. Keep this terminal open.
5. Open a second terminal and check that every container is running:

   ```bash
   docker compose ps
   ```
6. Open the **Ports** tab at the bottom of VS Code. Click the globe icon next to a port to open that service in your browser (see the table below).
7. Wait 2 to 3 minutes. The first results appear on the dashboard after the first check cycle.

**Stop the project:**

```bash
docker compose down
```

**Reset everything, including stored data:**

```bash
docker compose down -v
```

**Run on your own computer instead:** install Docker Desktop, clone the repository and run the same `docker compose up --build` command. The ports are the same, with `localhost` in place of the Codespaces link.

## Services and ports

| Service | Port | Login | Purpose |
|---|---|---|---|
| Dashboard | 8000 | none | Live website health and Pipeline health pages |
| Grafana | 3000 | `admin` / `admin` | Pipeline graphs |
| RabbitMQ management | 15672 | `guest` / `guest` | Queues, consumers, dead-letter queue |
| Prometheus | 9090 | none | Metrics |

To see the list of services in this project:

```bash
docker compose config --services
```

## Status rules and data handling

| Rule | Behaviour |
|---|---|
| **UP** | The site answered and `response_ms` is 1000 or less |
| **SLOW** | The site answered and `response_ms` is greater than 1000 |
| **DOWN** | The request timed out or failed |
| **Validation** | Every message is checked with Pydantic before it is saved |
| **Deduplication** | `UNIQUE (website, checked_at)` in PostgreSQL, so the same check is saved only once |
| **Retries** | A failing message is retried 3 times, then moved to the dead-letter queue |
| **Uptime (1h)** | Share of checks in the last hour that were not DOWN |

**Data sources**

- A CSV list of websites in `inbox/`, checked by an active pinger that records response time.
- The public GitHub and Cloudflare Status APIs (no API key needed). A Postman collection that tests both is in `docs/`.

## Demo: fault tolerance, idempotency, live DOWN

Run these while the project is up and the dashboard is open.

**1. Fault tolerance: stop one worker**

```bash
docker compose ps                      # find a worker container name
docker stop <worker-container-name>
```

In RabbitMQ (port 15672, Queues tab) the consumers drop from 4 to 3. The dashboard keeps updating because the other workers take over.

```bash
docker start <worker-container-name>   # bring it back
```

**2. Idempotency: send the same batch again**

Send a batch that was already processed. Then compare the row count before and after:

```bash
docker compose exec <postgres-service> psql -U <user> -d <database> -c "SELECT COUNT(*) FROM checks;"
```

The count does not increase, because duplicate `(website, checked_at)` pairs are ignored.

**3. Live DOWN: stop the test site**

```bash
docker compose stop test-site
```

Within about a minute the dashboard shows `test-site` as **DOWN** and adds an alert. Start it again with:

```bash
docker compose start test-site
```

## Screenshots

| Live website health | Pipeline health |
|---|---|
| ![Live website health](docs/screenshots/live-health.png) | ![Pipeline health](docs/screenshots/pipeline-health.png) |

| Grafana | RabbitMQ |
|---|---|
| ![Grafana](docs/screenshots/grafana.png) | ![RabbitMQ](docs/screenshots/rabbitmq.png) |

## Troubleshooting

| Problem | What to do |
|---|---|
| Dashboard is empty | Wait 2 to 3 minutes for the first check cycle, then check `docker compose ps` |
| A container keeps restarting | Run `docker compose logs <service-name>` and read the last lines |
| Port page does not open in Codespaces | Open the **Ports** tab and click the globe icon for that port |
| `port is already allocated` | Another program uses that port. Stop it, or run `docker compose down` and start again |
| Changes to the dashboard do not show | Run `docker compose up -d --build dashboard`, then hard refresh with `Ctrl + Shift + R` |
| Old data causes confusion | Run `docker compose down -v` and start again |

## Team

| Name | Student ID |
|---|---|
| Eman Asghar | 2025-AI-316 |
| Malaika Hanif | 2025-AI-313 |

## License

See the [LICENSE](LICENSE) file.
