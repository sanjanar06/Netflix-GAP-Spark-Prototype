# Architecture Overview

This guide explains the **system architecture** of this Netflix-style game analytics platform. For Spark internals, see [SPARK_DEEP_DIVE.md](SPARK_DEEP_DIVE.md).

---

## Overall System Architecture

![Overall Architecture](img/Architecture.png)

### Components

1. **Game Event Simulator** - Generates realistic game events (sessions, crashes, level completions)
2. **Kafka** - Message queue with 6 topics (game-events has 8 partitions)
3. **Spark Cluster** - 1 master + 1 worker processing data in parallel
4. **Streaming Analytics** - Real-time aggregations (5-minute windows)
5. **Batch Analytics** - Daily/weekly reports (retention, engagement)
6. **Outputs** - Console, Parquet files, dashboard

**Key Insight**: Kafka partitions map directly to Spark partitions. The `game-events` topic has 8 partitions, allowing Spark to process up to 8 partitions in parallel.

---

## Docker Orchestration

![Docker Setup](img/DockerOrchestration.png)

### Containers

- **Kafka (KRaft mode)**: Message queue with 6 topics, default 4 partitions per topic
- **Spark Master**: Coordinates workers, manages job scheduling  
- **Spark Worker**: Executes tasks (2 cores, 2GB RAM)

**Why Docker?** Makes it easy to spin up a distributed cluster on your laptop. In production, you'd have multiple physical workers across machines.

**Note**: This setup uses 1 worker for simplicity. You can add more workers in `docker-compose.yml` to truly see distributed processing.

---

## Data Flow

### Streaming Pipeline

![Streaming DAG](img/StreamingDAG.png)

**Flow:**
1. **Event Simulator** → Sends events to Kafka topic `game-events`
2. **Kafka** → Buffers events across 8 partitions
3. **Spark Streaming** → Reads micro-batches (every 10-30 seconds)
4. **Aggregations** → Windows events by 5-minute intervals, groups by `game_id`
5. **Outputs** → Console (for monitoring) + Parquet files (for storage)

**What's computed:**
- Active players per game per window
- Session counts (started vs ended)
- Game health incidents (crashes, lag, low FPS)

---

### Batch Pipeline

![Batch DAG](img/BatchDAG.png)

**Flow:**
1. **Read** → Parquet files written by streaming pipeline
2. **Complex Analytics** → Window functions, cohort analysis, segmentation
3. **Outputs** → Parquet files in `output/analytics/`

**What's computed:**
- **DAU/MAU** - Daily/Monthly Active Users
- **Retention Cohorts** - 7-day, 28-day retention rates
- **Player Segmentation** - Whales, casuals, at-risk, churned
- **Level Progression** - Completion rates, difficulty analysis
- **Weekly Trends** - Growth metrics over time

---

## Batch vs Streaming

| Aspect | Streaming Pipeline | Batch Pipeline |
|--------|-------------------|----------------|
| **Input** | Kafka topics | Parquet files |
| **Latency** | 10-30 seconds | Run on-demand |
| **Aggregations** | Simple (count, sum, HyperLogLog) | Complex (window functions, joins) |
| **State** | In-memory (windowed) | None (recompute) |
| **Use Case** | Real-time monitoring | Historical analysis |

**Why both?**
- **Streaming**: Immediate alerts, live dashboards
- **Batch**: Deep analysis that doesn't need real-time updates

---

## Kafka Topics

The setup script creates 6 topics:

| Topic | Partitions | Retention | Purpose |
|-------|-----------|-----------|---------|
| `game-events` | 8 | 24 hours | Main event stream |
| `player-sessions` | 4 | 7 days | Session tracking |
| `game-performance` | 4 | 24 hours | FPS, latency metrics |
| `player-actions` | 4 | 7 days | In-game actions |
| `analytics-output` | 4 | 30 days | Aggregated results |
| `dlq-events` | 2 | 7 days | Dead letter queue |

**Why multiple topics?**
- Separate concerns (events vs metrics)
- Different retention policies
- Easier to scale consumers independently

---

## Processing Guarantees

### Exactly-Once Semantics

This pipeline implements **exactly-once** processing:

1. **Kafka offsets tracked** in checkpoints
2. **Idempotent writes** to Parquet (same data → same output)
3. **State recovery** from checkpoints on failure

**What this means:**
- No duplicate events processed
- No lost events
- Can restart failed jobs safely

---

## Monitoring

### Spark UIs

**Master UI:** http://localhost:8080
- Worker status
- Resource allocation
- Running applications

**Application UI:** http://localhost:4040 (while job runs)
- Job execution (DAG visualization)
- Task metrics
- Shuffle read/write
- Memory usage

### Logs

```bash
# Streaming job logs
docker logs spark-master

# Worker logs
docker logs spark-worker

# Kafka logs
docker logs kafka-kraft
```

---

## Scalability

### Current Setup
- 1 Spark worker (2 cores, 2GB RAM)
- Kafka: 8 partitions on `game-events`
- ~50 events/second

### To Scale 10x

1. **Add more Spark workers**
   ```yaml
   # In docker-compose.yml
   spark-worker-2:
     # Same config as spark-worker
   ```

2. **Increase executor resources**
   ```python
   .config("spark.executor.memory", "4g")
   .config("spark.executor.cores", "4")
   ```

3. **Increase Kafka partitions**
   ```bash
   # More partitions = more parallelism
   kafka-topics --alter --topic game-events --partitions 16
   ```

4. **Tune shuffle partitions**
   ```python
   .config("spark.sql.shuffle.partitions", "16")  # 2-4x cores
   ```

---

## Summary

| Component | Technology | Why This Choice |
|-----------|-----------|-----------------|
| **Message Queue** | Kafka (KRaft) | No ZooKeeper dependency, simple setup |
| **Processing** | Spark | Unified batch + streaming API |
| **Storage** | Parquet | Columnar format, excellent compression |
| **Orchestration** | Docker Compose | Easy local development |

**Architecture Pattern:** Lambda architecture (batch + streaming layers)

**Next Steps:**
- See [QUICKSTART.md](QUICKSTART.md) to run the pipeline
- See [SPARK_DEEP_DIVE.md](SPARK_DEEP_DIVE.md) to understand Spark internals
- See [TROUBLESHOOTING_GUIDE.md](TROUBLESHOOTING_GUIDE.md) for common issues
