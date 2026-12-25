# TTC Streaming Pipeline

Modern data engineering project that ingests live TTC subway departures, enriches them with headway analytics, and surfaces the results through an internal API and alerting layer. Everything runs locally so I can prototype quickly and iterate without cloud costs.

![CI](https://github.com/asm675/TTC/actions/workflows/ci.yml/badge.svg)

## What I Built
- **Real-time ingestion**: a lightweight Python producer (`Producer.py`) polls the TTC next-train service once a minute for all four platforms at Bloor-Yonge (Lines 1 and 2) and produces structured snapshots to a Kafka-compatible topic.
- **Streaming analytics**: Spark Structured Streaming (`spark_ttc_stream.py`) parses those snapshots, flattens nested route data, and calculates headway metrics for each route and platform, including rolling averages, standard deviation, and anomaly flags.
- **Operational data store**: MongoDB persists the raw snapshots, enriched departures, and analytical metrics for inspection and alerting.
- **Observability API**: a FastAPI service (`api/main.py`) exposes health checks and metrics queries, and schedules background jobs that notify a Slack webhook when data gets stale or headways look abnormal.

The goal is to demonstrate end-to-end ownership: ingest, process, store, and monitor a real-time transit dataset using production-grade tooling.

## Run It
You need Docker with Compose. No accounts or keys are required.

```bash
docker compose up --build
```

The first build takes a few minutes. Then open <http://localhost:8000/docs> to try the API. Headways appear once two trains have left a platform, and anomaly flags after five headways.

To see everything at once, including an anomaly, replay the recorded sample instead of polling the live service:

```bash
REPLAY_FILE=sample_data/snapshots.jsonl docker compose up --build
```

In PowerShell, run `$env:REPLAY_FILE = "sample_data/snapshots.jsonl"` first, then `docker compose up --build`.

Run `docker compose down -v` when switching between sample and live data, so the two don't mix. In PowerShell, also run `Remove-Item Env:REPLAY_FILE` to go back to live data.

The sample is a real recording from December 25, 2026, with one northbound Line 1 train removed to simulate a delay.

For Slack alerts, copy `.env.example` to `.env` and add an incoming webhook URL.

| Endpoint | What it shows |
|---|---|
| `/health` | Whether data is still arriving |
| `/metrics/headways/summary?minutes=180` | Average, p95 and gap rate |
| `/alerts/gap` | Headways far from what is typical |
| `/alerts/freshness` | Age of the newest snapshot |
| `/alerts/scheduler` | Background jobs and their next run |

`docker compose down` stops it and keeps the data. Adding `-v` deletes the data too.

## Architecture
```text
TTC Feed --> Kafka (Redpanda) --> Spark Streaming --> MongoDB
                                           |
                                           v
                                        FastAPI
                                           |
                                           v
                                          Slack
```

- **Kafka / Redpanda**: durable transport layer for streaming snapshots.
- **Spark**: handles schema onboarding, nested JSON explosion, and per-platform headway calculations with window functions.
- **MongoDB**: holds the raw snapshots, flattened departures, and headway metrics that power API responses and alert logic, plus a record of alerts already sent.
- **FastAPI + APScheduler**: central status layer that both exposes metrics and runs scheduled checks.
- **Slack**: optional notification channel wired through an incoming webhook. Each anomaly is reported once.

## How Headways Are Measured
The TTC service only says how many minutes away the next few trains are, and every poll repeats trains that the last poll already listed. The Spark job compares consecutive polls of a platform to tell when a train has left, then measures the time between departures. A headway is flagged when it is more than three standard deviations from the previous ten on that platform.

Limits:
- Predictions are whole minutes, so headways are accurate to about a minute. The z-score uses a minimum standard deviation that matches this rounding.
- If polling stops for more than three minutes, the next headway is left empty instead of guessed.
- I found no public documentation for the TTC's next-train service, so it could change without notice.

## Repository Layout
```text
.
|-- api/                  FastAPI application, Dockerfile, requirements
|-- sample_data/          Recorded snapshots for replay
|-- tests/                Unit tests and the full-system check that CI runs
|-- Producer.py           Kafka producer polling the TTC next-train service
|-- spark_ttc_stream.py   Spark job that parses, enriches, and persists the stream
|-- docker-compose.yml    Local stack (Redpanda, MongoDB, producer, Spark job, API)
|-- .env.example          Optional settings, copied to .env (gitignored)
`-- README.md
```

## Highlights
- Builds a fully local streaming stack using Redpanda, Spark 3.5, MongoDB, and FastAPI.
- Applies windowed analytics to live transit data, surfacing gap detection via z-scores and configurable thresholds.
- Demonstrates how to orchestrate background tasks inside a FastAPI lifespan using APScheduler.
- Uses Slack webhooks for lightweight alerting, keeping the feedback loop tight during development.
- Container setup (Dockerfiles + compose) makes the components portable even though they run on my machine.
- CI starts the whole stack with sample data and follows it from Kafka to the Slack message.

## Tests
With Python 3.11 and Java 17 installed:

```bash
pip install -r requirements-dev.txt
pytest
```

## Future Ideas
- Add automated anomaly evaluation using historical baselines beyond rolling windows.
- Package the API as a public-facing dashboard experience.
- Explore lightweight front-end visualizations or embed the metrics into a Streamlit app.
