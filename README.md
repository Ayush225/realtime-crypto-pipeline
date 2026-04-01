# Realtime Crypto Data Pipeline

A production-grade realtime data pipeline built with Apache Kafka, PySpark Structured Streaming, Delta Lake (Bronze/Silver/Gold medallion architecture), Redis, FastAPI and a live React dashboard.

## Architecture
```
Coinbase API → Python Producer → Apache Kafka → PySpark Structured Streaming
     → Delta Lake (Bronze / Silver / Gold) → Redis → FastAPI WebSocket → Live Dashboard
```

## Tech Stack

| Layer | Tool |
|-------|------|
| Data source | Coinbase public API (free, no key) |
| Message queue | Apache Kafka + Zookeeper (Docker) |
| Stream processing | PySpark 3.5.1 Structured Streaming |
| Storage | Delta Lake — Bronze / Silver / Gold |
| Hot cache | Redis (Docker) |
| Backend | FastAPI + WebSocket |
| Frontend | HTML + Chart.js — live price chart |
| Infrastructure | Docker Compose |

## What it does

- Fetches live BTC, ETH and SOL prices from Coinbase every second
- Publishes each price as a JSON message to a Kafka topic
- PySpark reads from Kafka in 3-second micro-batches and writes to three Delta Lake layers:
  - **Bronze** — raw events, nothing changed, full replay capability
  - **Silver** — deduplicated, validated, price > 0 filtered
  - **Gold** — aggregated per symbol (avg, high, low, last price)
- Latest prices written to Redis for sub-millisecond reads
- FastAPI server pushes prices to browser via WebSocket every second
- Live dashboard shows price cards and a BTC chart drawing itself in realtime

## How to run

### Prerequisites
- Python 3.11
- Docker Desktop
- Java 11+

### 1. Start infrastructure
```bash
docker-compose up -d
```

### 2. Install dependencies
```bash
pip install pyspark==3.5.1 delta-spark kafka-python redis fastapi uvicorn requests
```

### 3. Start the producer
```bash
python producer.py
```

### 4. Start the Delta Lake pipeline
```bash
python delta_stream.py
```

### 5. Start the dashboard server
```bash
uvicorn server:app --host 0.0.0.0 --port 8000
```

### 6. Open the dashboard
Go to `http://localhost:8000`

## Delta Lake — time travel
```python
# Read current Gold table
spark.read.format("delta").load("delta/gold").show()

# Read Gold table at version 0 (time travel)
spark.read.format("delta").option("versionAsOf", 0).load("delta/gold").show()
```

## Pipeline output
```
[BRONZE] batch 0 — 3 rows
[SILVER] batch 0 — 3 rows
[GOLD] BTC = $66673.505
[GOLD] ETH = $2043.695
[GOLD] SOL = $80.615
```
```

Save it, then push:
```
git add README.md
git commit -m "add README with architecture and setup guide"
git push
