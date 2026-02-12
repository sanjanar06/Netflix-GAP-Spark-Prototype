# Phase 2 Testing Guide - Spark Streaming Pipeline

## 🎯 What We Built

Phase 2 adds the **core Spark Streaming pipeline** with deep architectural insights:

### Files Created
- ✅ `scripts/streaming_analytics.py` - Main streaming job (500+ lines with architecture comments)
- ✅ `notebooks/spark_architecture_deep_dive.ipynb` - Interactive exploration
- ✅ `SPARK_ARCHITECTURE.md` - Comprehensive architecture guide
- ✅ `run_streaming.sh` - Job submission helper

### Architecture Concepts Covered
1. **Driver vs Executors** - Execution model
2. **DAG Execution** - How Spark optimizes your code  
3. **Partitioning Strategies** - Key to parallelism
4. **Shuffle Operations** - Performance killer
5. **State Management** - Windowed aggregations
6. **Checkpointing** - Fault tolerance
7. **Watermarking** - Late data handling

---

## 🧪 End-to-End Test

Let's verify everything works together!

### Step 1: Start Infrastructure

```bash
cd /Users/sanjanareji/Documents/Projects/spark-streaming-gap/netflix-games-analytics

# Start Kafka + Spark
docker-compose up -d

# Wait 30 seconds for services to initialize
sleep 30

# Verify all services are running
docker-compose ps
```

Expected output: All services should show "Up" status

### Step 2: Create Kafka Topics

```bash
./setup_kafka.sh
```

Expected output:
```
✅ All topics created successfully!
game-events
player-sessions
...
```

### Step 3: Start Event Simulator

```bash
# In a NEW terminal window
cd /Users/sanjanareji/Documents/Projects/spark-streaming-gap/netflix-games-analytics
source venv/bin/activate  # If using virtual environment

# Generate events at 50/second for testing
python scripts/game_event_simulator.py --rate 50
```

Expected output:
```
📈 Events published: 100 | Rate: 50.2/s | Active sessions: 15
```

### Step 4: Run Spark Streaming Job

```bash
# In ANOTHER terminal window
./run_streaming.sh
```

**What happens**:
1. Copies streaming script to Spark master
2. Submits job with Kafka dependencies
3. Starts processing events in real-time

Expected output:
```
✅ ALL STREAMING QUERIES STARTED
Active Queries:
  - player_activity_console
  - game_health_console
  - player_activity_parquet
  - game_health_parquet

📊 Spark UI: http://localhost:8080
```

### Step 5: Monitor the Pipeline

#### A. Watch Console Output

You should see real-time aggregations printed every 10 seconds:

```
-------------------------------------------
Batch: 5
-------------------------------------------
+-------------------+-------------------+-------------------------+--------------+------------+---------------+-------------+--------------+
|window_start       |window_end         |game_id                  |active_players|total_events|active_sessions|new_sessions|ended_sessions|
+-------------------+-------------------+-------------------------+--------------+------------+---------------+-------------+--------------+
|2024-01-15 10:30:00|2024-01-15 10:35:00|netflix_adventure_quest  |25            |450         |30             |5            |2             |
```

#### B. Check Spark UI

1. Open browser: `http://localhost:8080`
2. Click on the running application
3. Explore:
   - **Jobs** tab: See micro-batches processing
   - **Stages** tab: See DAG and task execution
   - **Executors** tab: Memory and task metrics
   - **SQL** tab: Query plans and duration

#### C. Verify Parquet Output

```bash
# Check that files are being written
ls -lh output/player_activity/
ls -lh output/game_health/

# Read back the data with Spark
docker exec -it spark-master pyspark --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0

# In PySpark shell:
df = spark.read.parquet("/opt/spark-output/player_activity")
df.show(truncate=False)
df.printSchema()
```

---

## 🎓 Architecture Exploration

### Explore the Jupyter Notebook

```bash
# Start Jupyter
jupyter notebook notebooks/spark_architecture_deep_dive.ipynb
```

**Key Experiments**:
1. Partition distribution analysis
2. DAG visualization with `.explain()`
3. Shuffle operation comparison
4. Broadcast join vs regular join
5. Partition skew detection

### Key Metrics to Monitor

#### In Spark UI → Stages:

1. **Shuffle Read/Write**
   - How much data moved across network?
   - Large shuffle = performance bottleneck

2. **Task Duration**
   - Are some tasks taking much longer? (skew)
   - Median vs Max task time ratio

3. **Spill (Memory) / Spill (Disk)**
   - If non-zero → memory pressure
   - Need to increase executor memory or partitions

4. **Number of Tasks**
   - Should match number of partitions
   - Too few = underutilized
   - Too many = overhead

#### In Streaming Tab:

1. **Input Rate** - Events/second from Kafka
2. **Processing Rate** - Events/second processed
3. **Batch Duration** - Time to process each micro-batch
4. **Scheduling Delay** - Backlog if processing slower than input

---

## 🐛 Troubleshooting

### Issue 1: "Cannot connect to Kafka"

**Symptoms**: 
```
org.apache.kafka.common.errors.TimeoutException
```

**Solution**:
```bash
# Check Kafka is running
docker logs kafka-kraft

# Verify topic exists
docker exec kafka-kraft kafka-topics.sh --list --bootstrap-server localhost:9092

# Test producer
docker exec kafka-kraft kafka-console-producer.sh --bootstrap-server localhost:9092 --topic game-events
```

### Issue 2: "Not enough memory"

**Symptoms**:
```
ExecutorLostFailure
Container killed by YARN for exceeding memory
```

**Solution**:
```yaml
# In docker-compose.yml, increase executor memory
spark-worker:
  environment:
    - SPARK_WORKER_MEMORY=4G  # Increase from 2G
```

### Issue 3: "Slow processing"

**Symptoms**: Batch duration > 30 seconds

**Debug Steps**:
1. Check Spark UI → Which stage is slow?
2. Look for huge shuffle read/write
3. Check for task skew (one task takes 10x longer)
4. Increase shuffle partitions:
   ```python
   .config("spark.sql.shuffle.partitions", "16")  # Increase from 8
   ```

### Issue 4: "State store errors"

**Symptoms**:
```
StateStore threw exception
```

**Solution**:
```bash
# Clear checkpoints and restart
rm -rf data/checkpoints/*
# Restart streaming job
```

---

## ✅ Success Criteria

You should see:

1. ✅ Event simulator publishing ~50 events/second
2. ✅ Spark consuming and processing events
3. ✅ Console showing aggregations every 10 seconds
4. ✅ Parquet files growing in `output/` directory
5. ✅ Spark UI showing healthy metrics:
   - Input rate ≈ Processing rate
   - No spill to disk
   - Reasonable task durations (<5 seconds)
6. ✅ Checkpoints being written to `data/checkpoints/`

---

## 🎯 Architecture Learning Checkpoints

After running the pipeline, you should understand:

### 1. How partitions affect parallelism
- [ ] Can explain 1 partition = 1 task
- [ ] Know how to check partition count
- [ ] Understand when to repartition

### 2. What causes shuffles
- [ ] Can identify shuffle in execution plan
- [ ] Know operations that trigger shuffle
- [ ] Understand broadcast join optimization

### 3. Streaming state management
- [ ] Know what watermarking does
- [ ] Understand checkpointing purpose
- [ ] Can explain exactly-once semantics

### 4. Performance debugging
- [ ] Can read Spark UI metrics
- [ ] Know how to detect skew
- [ ] Understand shuffle size implications

---

## 🚀 Next Steps

Once you've verified Phase 2 works:

**Phase 3**: Batch Analytics (Coming Next)
- Historical data analysis
- DAU/MAU calculations
- Player segmentation
- Trend analysis

**Phase 4**: Visualization Dashboard
- Real-time metrics display
- Interactive analytics

---

## 📝 Interview Preparation

### What to Highlight

When discussing this project in interviews:

1. **"I built a streaming pipeline processing game events..."**
   - Mention Kafka → Spark → Parquet data flow
   - Emphasize understanding of exactly-once semantics

2. **"I optimized for performance by..."**
   - Proper partitioning strategy
   - Minimizing shuffles
   - Using broadcast joins where appropriate

3. **"I implemented stateful streaming with..."**
   - Windowed aggregations
   - Watermarking for late data
   - Checkpointing for fault tolerance

4. **"I debugged issues using..."**
   - Spark UI metrics
   - Execution plan analysis (`.explain()`)
   - Partition distribution analysis

### Sample Interview Question

**"Walk me through how a Spark Structured Streaming job processes a batch of data from Kafka"**

**Your Answer** (based on this project):

1. **Driver queries Kafka** for new offsets since last batch
2. **Creates micro-batch DataFrame** with new data
3. **Parses JSON** events (narrow transformation)
4. **Applies watermark** to determine which windows to update
5. **Groups by window + game_id** (triggers shuffle)
6. **Aggregates metrics** in each partition
7. **Writes to sinks** (console + parquet)
8. **Commits offsets to checkpoint** for fault tolerance
9. **Updates state store** with window state
10. **Repeats** for next batch

---

**Phase 2 Complete!** Test it and explore the architecture. 🚀
