# Quick Start Guide

## Prerequisites

Make sure you have these installed:

- **Docker Desktop** (Mac/Windows) or **Docker Engine** (Linux)
- **Docker Compose** (usually comes with Docker Desktop)
- **8GB+ RAM** allocated to Docker

**Check your setup:**
```bash
docker --version          # Should be 20.10+
docker-compose --version  # Should be 1.29+
```

---

## Setup

### 1. Start the Cluster

```bash
# From project root
cd /path/to/Netflix-GAP-Spark-Prototype

# Start all containers (Kafka, Spark master, 2 workers)
docker-compose up -d
```

**What's happening:**
- Kafka container starts (port 9092)
- Spark master starts (web UI on port 8080)
- Spark worker connect to master

**Check status:**
```bash
docker-compose ps
```

You should see the below containers running:
- `kafka`
- `spark-master`
- `spark-worker`

---

### 2. Create Kafka Topics

```bash
./scripts/setup_kafka.sh
```

**What's happening:**
- Creates 6 topics for different event types:
  - `game-events` (8 partitions) - Main event stream
  - `player-sessions` (4 partitions)
  - `game-performance` (4 partitions)
  - `player-actions` (4 partitions)
  - `analytics-output` (4 partitions)
  - `dlq-events` (2 partitions) - Dead letter queue
- Configures retention (24 hours to 30 days depending on topic)

**Verify:**
```bash
docker exec kafka-kraft /opt/kafka/bin/kafka-topics.sh --list --bootstrap-server localhost:9092
```

---

### 3. Start Event Simulator

```bash
./run_streaming.sh simulator
```

**What's happening:**
- Generates fake game events (sessions, crashes, level completions)
- Sends ~10 events/second to Kafka
- Simulates 5 different games

**You'll see:**
```
Sending events to Kafka...
Event: user_123 started session in game_001
Event: user_456 completed level 5 in game_002
...
```

**Leave this terminal running!**

---

### 4. Start Streaming Analytics

**Open a new terminal:**

```bash
./run_streaming.sh analytics
```

**What's happening:**
- Spark reads events from Kafka (micro-batches every 10 seconds)
- Computes 5-minute windowed aggregations:
  - Active players per game
  - Session counts
  - Game health incidents (crashes, lag)
- Writes results to console + Parquet files

**You'll see output like:**
```
+-------------------+-------------------+--------+--------------+
|window_start       |window_end         |game_id |active_players|
+-------------------+-------------------+--------+--------------+
|2026-02-16 10:30:00|2026-02-16 10:35:00|game_001|42            |
|2026-02-16 10:30:00|2026-02-16 10:35:00|game_002|38            |
+-------------------+-------------------+--------+--------------+
```

**Leave this running too!**

---

### 5. (Optional) View Dashboard

**Open a third terminal:**

```bash
./run_streaming.sh dashboard
```

**What's happening:**
- Starts a Plotly dashboard
- Reads from Parquet files and Kafka
- Updates every 5 seconds

**Open browser:**
```
http://localhost:8050
```

You'll see interactive charts:
- Player count timelines
- Session metrics
- Game health incidents

---

## What Each Component Does

| Component | What It Does | Where to See It |
|-----------|-------------|-----------------|
| **Kafka** | Buffers events in 6 topics (game-events has 8 partitions) | N/A (internal queue) |
| **Event Simulator** | Generates fake events | Terminal output |
| **Streaming Analytics** | Processes events in real-time | Terminal + Parquet files |
| **Dashboard** | Visualizes metrics | http://localhost:8050 |
| **Spark Master** | Coordinates workers | http://localhost:8080 |
| **Spark UI** | Shows job execution | http://localhost:4040 (while job runs) |

---

## Viewing Results

### Console Output

Both terminals (simulator + analytics) show real-time activity.

**Streaming analytics shows:**
- Player activity (every 10 seconds)
- Game health incidents (crashes, lag)
- Processing metrics (records/batch, latency)

---

### Parquet Files

Data is saved to `output/streaming_metrics/`:

```bash
ls -lh output/streaming_metrics/
```

**Directories:**
- `player_activity/` - Active players per game per window
- `game_health/` - Incident counts and affected users
- `raw_events/` - All events (partitioned by `game_id`)

**Read with PySpark:**
```python
df = spark.read.parquet("output/streaming_metrics/player_activity")
df.show()
```

---

### Spark Web UIs

#### Master UI (http://localhost:8080)
- Worker status (alive/dead)
- Resource allocation (cores, memory)
- Running applications

#### Application UI (http://localhost:4040)
- **Only available while job is running**
- Shows:
  - DAG visualization
  - Task execution times
  - Shuffle read/write metrics
  - Executor memory usage

**Pro tip**: Keep this open while running analytics to see how Spark executes your code!

---

## Run Batch Analytics

After streaming has run for a few minutes:

```bash
./run_batch.sh
```

**What it does:**
- Reads Parquet files of raw data dumped by streaming job
- Computes:
  - Daily Active Users (DAU)
  - 7-day retention cohorts
  - Player segmentation (whales, casuals, churned)
  - Level progression analysis

**Output:**
```bash
ls -lh output/batch_metrics/
```

---

## Stop Everything

```bash
# Stop streaming analytics (Ctrl+C in terminal)
# Stop event simulator (Ctrl+C in terminal)
# Stop dashboard (Ctrl+C in terminal)

# Stop all containers
docker-compose down
```

**Keep data:** Containers stop but data persists in `output/` folder.

**Clean slate:**
```bash
docker-compose down -v  # Remove volumes
rm -rf output/*          # Delete local files
```

---

## Troubleshooting

### Containers won't start
```bash
# Check Docker resources
docker system df

# Make sure ports aren't in use
lsof -i :9092  # Kafka
lsof -i :8080  # Spark Master
```

### No events in streaming analytics

1. **Check simulator is running** (should see "Sending events..." in terminal)
2. **Check Kafka has events:**
   ```bash
   docker exec -it kafka kafka-console-consumer \
     --bootstrap-server localhost:9092 \
     --topic game-events \
     --from-beginning \
     --max-messages 10
   ```

### Spark job fails

See [TROUBLESHOOTING_GUIDE.md](TROUBLESHOOTING_GUIDE.md) for common issues:
- Memory errors
- Checkpoint corruption
- Kafka connection issues

---

## Next Steps

1. **Explore the code** - Start with `scripts/streaming_analytics.py`
2. **Read architecture guide** - [ARCHITECTURE.md](ARCHITECTURE.md) explains state management, watermarking, checkpoints
3. **Modify windows** - Try changing from 5-minute to 1-minute windows
4. **Scale up** - Add more Spark workers in `docker-compose.yml`
5. **Experiment** - Generate 10x more events and watch shuffle metrics in Spark UI

---

**Questions?** Check [README.md](README.md) for full documentation.
