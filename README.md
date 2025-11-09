# GNN-LOGS-MVP

A demo application for generating and replaying logs into Kafka.

## Overview

This project contains a log producer that reads log files from a data directory and replays them into a Kafka topic as JSON messages. The producer can:
- Read various log formats (.log, .txt, .jsonl, optionally .gz)
- Extract and normalize timestamps
- Infer service names from filenames/directories
- Replay at configurable speeds (1x, 5x, 10x, etc.) or fixed QPS
- Fall back to stdout if Kafka is unavailable

## Quick Start

### Prerequisites
- Python 3.11+
- Docker and Docker Compose
- Kafka (running separately or via external network)

### Local Development

1. **Set up virtual environment:**
   ```bash
   make venv
   ```

2. **Add log files to `./data/` directory**

3. **Run locally:**
   ```bash
   make run-local BOOTSTRAP=localhost:9092
   ```

### Docker

1. **Build and run:**
   ```bash
   make run
   ```

2. **Or manually:**
   ```bash
   make build
   make up
   make logs
   ```

## Configuration

- `TOPIC`: Kafka topic name (default: `logs.raw`)
- `BOOTSTRAP`: Kafka bootstrap servers (default: `kafka:9092`)
- `SPEED`: Replay speed multiplier (default: `5x`)
- `DATA_DIR`: Directory containing log files (default: `./data`)

## Monitoring Kafka

### Option 1: Kafka UI (Web Interface) - Recommended

Start the Kafka UI service and open it in your browser:

```bash
make kafka-ui
```

This will:
- Start Kafka UI container
- Open http://localhost:8080 in your browser
- Allow you to browse topics, view messages, monitor consumers, etc.

### Option 2: Command Line Consumer

**View messages in real-time:**
```bash
make consume
```

**View messages as pretty-printed JSON:**
```bash
make consume-json
```

**Check topic information:**
```bash
make topic-info
```

**List all topics:**
```bash
make topic-list
```

**Get message statistics:**
```bash
make topic-stats
```

### Option 3: Direct Docker Commands

If you prefer using Docker directly:

```bash
# Consume messages
docker exec -it kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic logs.raw \
  --from-beginning

# Describe topic
docker exec -it kafka kafka-topics \
  --bootstrap-server localhost:9092 \
  --describe --topic logs.raw
```

## Dev Setup

## Architecture

## Stack