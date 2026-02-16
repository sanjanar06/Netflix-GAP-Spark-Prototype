# Netflix-GAP-Spark-Prototype

I've taken inspiration from Netflix's Games Analytics Platform (GAP). While Netflix's production system uses Flink, Druid, and Iceberg, I built this prototype with Spark to understand the trade-offs and learn how Spark works internally.

![Pipeline](docs/img/Pipeline.png)

For more information on Netflix Games Analytics Platform, refer to [
Lessons Learned: Building a Scalable Game Analytics Platform at Netflix](https://www.youtube.com/watch?v=IAZmXoPhM5U)  

## Project Overview

This is a **real-time game analytics pipeline** that processes player events using Spark Structured Streaming. Think of it like Netflix's internal analytics platform, but simplified for learning:

- **Real-time monitoring**: Track active players, session counts, and game health incidents as they happen
- **Batch analytics**: Analyze player retention, engagement patterns, and level progression
- **Event-driven architecture**: Kafka ingests game events (sessions, crashes, level completions)
- **Distributed processing**: Spark handles windowed aggregations with exactly-once semantics
- **Interactive dashboard**: Visualize metrics in real-time

## Netflix Production GAP Architecture

Netflix's production Games Analytics Platform uses a different tech stack optimized for scale:

```mermaid
graph TB
    A[Game Clients] -->|Events| B[API Gateway]
    B -->|Publish| C[Apache Kafka<br/>KRaft Mode]
    C -->|Stream| D[Apache Flink<br/>Data Mesh]
    D -->|Transform| E[Apache Iceberg<br/>Data Lake S3]
    D -->|Index| F[Apache Druid<br/>Real-time Analytics]
    D -->|Graph| G[Real-Time Distributed Graph<br/>Cassandra]
    F -->|Query| H[Dashboards & BI]
    G -->|Query| I[Cross-domain Analytics]
```

### This Prototype vs Netflix Production

| Component | Netflix Production | This Prototype |
|-----------|-------------------|----------------|
| **Stream Processing** | Apache Flink | Apache Spark Structured Streaming |
| **Data Lake** | Apache Iceberg on S3 | Parquet files (local) |
| **Real-time Analytics** | Apache Druid | Spark aggregations |
| **Graph Analytics** | Cassandra distributed graph | Not implemented |
| **Scale** | Billions of events/day | ~50 events/second |
| **Latency** | Sub-second | 10-30 seconds |

**Why the differences?**
- **Flink vs Spark**: Flink has true streaming (event-at-a-time), lower latency. Spark uses micro-batches for easier fault recovery.
- **Iceberg vs Parquet**: Iceberg adds ACID transactions, schema evolution, time travel on top of Parquet.
- **Druid**: Pre-aggregated data for instant queries at scale. This prototype recomputes on each query.

**What this prototype teaches**: Core distributed streaming concepts (partitioning, watermarking, state management, checkpointing) that apply to both Spark and Flink.

## Quick Setup

```bash
# 1. Start Docker containers (Kafka + Spark cluster)
docker-compose up -d

# 2. Create Kafka topic
./scripts/setup_kafka.sh

# 3. Start event simulator (generates fake game events)
./scripts/run_streaming.sh simulator

# 4. Start streaming analytics
./scripts/run_streaming.sh analytics

# 5. (Optional) View interactive dashboard
./scripts/run_streaming.sh dashboard
```

For more detailed walkthrough of the setup, please refer to [QUICKSTART.md](docs/QUICKSTART.md)

## Technologies

| Component | Technology | Purpose |
|-----------|-----------|---------|
| Message Queue | **Kafka** | Event ingestion across 6 topics |
| Processing | **Spark 3.5.0** | Distributed streaming + batch analytics |
| Orchestration | **Docker** | Containerized cluster (1 master, 1 worker) |
| Storage | **Parquet** | Columnar format for analytics |
| Language | **Python (PySpark)** | Spark application code |

## Project Structure

```
├── docs/                         # Documentation
│   ├── ARCHITECTURE.md
│   ├── QUICKSTART.md
│   ├── SPARK_DEEP_DIVE.md
│   └── TROUBLESHOOTING_GUIDE.md
├── src/                          # Python application code
│   ├── streaming_analytics.py
│   ├── batch_analytics.py
│   ├── game_event_simulator.py
│   └── real_time_dashboard.py
├── scripts/                      # Shell scripts
│   ├── setup_kafka.sh
│   ├── run_batch.sh
│   └── run_streaming.sh
├── img/                          # Architecture diagrams
└── docker-compose.yml
```

## Documentation

- **[QUICKSTART.md](docs/QUICKSTART.md)** - 5-minute getting started guide
- **[ARCHITECTURE.md](docs/ARCHITECTURE.md)** - System architecture and data flow
- **[SPARK_DEEP_DIVE.md](docs/SPARK_DEEP_DIVE.md)** - How Spark works internally (state, watermarks, checkpoints, performance tuning)
- **[TROUBLESHOOTING_GUIDE.md](docs/TROUBLESHOOTING_GUIDE.md)** - Common issues

## Learnings

This project teaches you to:
- Explain DAG execution from user code to tasks
- Debug slow Spark jobs using UI metrics
- Design partitioning strategy for skewed data
- Implement exactly-once processing in streaming
- Optimize shuffle-heavy operations
- Scale system to 10x traffic


