# Quick Reference - Key Files & Commands

## 🗂️ File Map

### Documentation (Read First)
| File | Purpose | Time to Read |
|------|---------|--------------|
| `LEARNING_GUIDE.md` | Step-by-step learning path | Start here! |
| `PROJECT_SUMMARY.md` | Quick overview | 5 min |
| `SPARK_ARCHITECTURE.md` | Deep-dive into Spark internals | 1-2 hours |
| `END_TO_END_TESTING.md` | How to run everything | 15 min |

### Core Implementation
| File | Lines | What It Does |
|------|-------|--------------|
| `scripts/game_event_simulator.py` | 234 | Generates realistic game events |
| `scripts/streaming_analytics.py` | 500+ | **MOST IMPORTANT** - Spark streaming with architecture comments |
| `scripts/batch_analytics.py` | 400+ | Historical analysis (DAU/MAU, retention, segmentation) |
| `scripts/real_time_dashboard.py` | 500+ | Streamlit visualization dashboard |

### Configuration
| File | What It Configures |
|------|-------------------|
| `docker-compose.yml` | Kafka + Spark infrastructure |
| `setup_kafka.sh` | Kafka topics with partitions |
| `requirements.txt` | Python dependencies |

### Helper Scripts
| Script | What It Does |
|--------|--------------|
| `run_streaming.sh` | Submit Spark streaming job |
| `run_batch.sh` | Run batch analytics |

---

## ⚡ Essential Commands

### Infrastructure
```bash
# Start everything
docker-compose up -d

# Check status
docker-compose ps

# Stop everything
docker-compose down

# View logs
docker logs -f kafka-kraft
docker logs -f spark-master
docker logs -f spark-worker

# Clean up data
rm -rf data/* output/*
```

### Kafka
```bash
# Create topics
./setup_kafka.sh

# List topics
docker exec kafka-kraft kafka-topics.sh --list --bootstrap-server localhost:9092

# Consume events (see raw data)
docker exec kafka-kraft kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic game-events \
  --from-beginning \
  --max-messages 10

# Describe topic (see partitions)
docker exec kafka-kraft kafka-topics.sh --describe \
  --bootstrap-server localhost:9092 \
  --topic game-events
```

### Event Generation
```bash
# Generate events at 50/second for 10 minutes
python scripts/game_event_simulator.py --rate 50 --duration 600

# Generate slower for debugging
python scripts/game_event_simulator.py --rate 10

# Run in background
python scripts/game_event_simulator.py --rate 50 &
```

### Spark Streaming
```bash
# Run streaming job
./run_streaming.sh

# Or manually
docker exec spark-master spark-submit \
  --master spark://spark-master:7077 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
  /opt/spark-apps/streaming_analytics.py

# Interactive PySpark shell
docker exec -it spark-master pyspark \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0
```

### Batch Analytics
```bash
# Run all analytics
./run_batch.sh

# Run specific analysis
docker exec spark-master python /opt/spark-apps/batch_analytics.py --dau-mau
docker exec spark-master python /opt/spark-apps/batch_analytics.py --retention
docker exec spark-master python /opt/spark-apps/batch_analytics.py --segmentation
```

### Dashboard
```bash
# Launch dashboard
streamlit run scripts/real_time_dashboard.py

# Specify port
streamlit run scripts/real_time_dashboard.py --server.port 8501
```

### Jupyter Notebook
```bash
# Start Jupyter
jupyter notebook notebooks/

# Or specific notebook
jupyter notebook notebooks/spark_architecture_deep_dive.ipynb
```

---

## 🔍 Debugging Commands

### Check Parquet Output
```bash
# List raw events (source of truth)
ls -lh output/raw_events/

# List streaming metrics
ls -lh output/streaming_metrics/player_activity/
ls -lh output/streaming_metrics/game_health/

# List batch analytics
ls -lh output/analytics/

# Read raw events with PySpark
docker exec -it spark-master pyspark
>>> df = spark.read.parquet("/opt/spark-output/raw_events")
>>> df.show()
>>> df.printSchema()
>>> df.count()
```

### Monitor Streaming
```bash
# Watch checkpoint directory
watch -n 1 ls -lh data/checkpoints/

# Check state store
ls -lh data/checkpoints/player_activity/state/
```

### Spark UI Navigation
```
http://localhost:8080  - Spark Master UI
  └─ Applications      - Running/completed jobs
      └─ Click job     - Job details
          ├─ Jobs      - Micro-batches (streaming) or stages (batch)
          ├─ Stages    - DAG visualization, task details
          ├─ Storage   - Cached DataFrames
          ├─ Environment - Configs
          ├─ Executors - Resource usage
          └─ SQL       - Query plans, metrics
```

### Useful Spark UI Metrics
- **Shuffle Read/Write**: How much data moved across network
- **Task Duration**: Check for skew (median vs max)
- **Spill (Memory/Disk)**: Memory pressure indicator
- **Input/Output**: Data read/written per stage

---

## 🧪 Quick Experiments

### Test Event Generation
```bash
# Generate 5 events and check format
python scripts/game_event_simulator.py --rate 1 --duration 5 &
sleep 6
docker exec kafka-kraft kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic game-events --from-beginning --max-messages 5 | jq '.'
```

### Test Partitioning
```python
# In PySpark shell  
df = spark.read.parquet("/opt/spark-output/raw_events")
print(f"Partitions: {df.rdd.getNumPartitions()}")

# See data distribution
df.rdd.mapPartitionsWithIndex(lambda idx, it: [(idx, sum(1 for _ in it))]).collect()
```

### Test Query Performance
```python
# Compare plans
df.filter(...).select(...).explain()
df.select(...).filter(...).explain()

# See shuffle operations
df.groupBy("game_id").count().explain()
```

---

## 📊 Key Paths

### Input
- Kafka: `localhost:9092`
- Topics: `game-events`, `player-sessions`, etc.

### Output
- Raw events (source of truth): `output/raw_events/`
- Streaming metrics: `output/streaming_metrics/player_activity/`, `output/streaming_metrics/game_health/`
- Batch analytics: `output/analytics/dau_mau/`, `output/analytics/retention_cohorts/`, etc.
- Checkpoints: `data/checkpoints/`

### Monitoring
- Spark Master UI: `http://localhost:8080`
- Dashboard: `http://localhost:8501`

---

## 🎯 Interview Cheat Sheet

### Common Questions & Where to Find Answers

**"Walk me through your project"**
→ Read: `PROJECT_SUMMARY.md`, Practice: Draw architecture

**"How does Spark execute this query?"**
→ Read: `SPARK_ARCHITECTURE.md` Section 2 (DAG Execution)
→ Practice: Use `.explain()` on queries

**"How would you handle data skew?"**
→ Read: `SPARK_ARCHITECTURE.md` Section 3 (Partitioning)
→ Practice: Notebook exercise on skew detection

**"Explain exactly-once semantics"**
→ Read: `SPARK_ARCHITECTURE.md` Section 6 (Checkpointing)
→ Code: `streaming_analytics.py` checkpoint configuration

**"How would you scale to 10x traffic?"**
→ Think: More Kafka partitions, more Spark executors
→ Read: `README.md` Netflix production scale section

---

## 💡 Pro Tips

1. **Always check Spark UI** after running jobs
2. **Use `.explain()`** before expensive operations
3. **Monitor checkpoint size** - indicates state growth
4. **Check partition count** - should match parallelism
5. **Compare batch durations** - should be < trigger interval

---

This is your **cliff notes** for the project. Bookmark this page! 🚀
