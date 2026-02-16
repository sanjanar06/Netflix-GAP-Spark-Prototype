# Spark Deep Dive

This guide explains **how Spark works internally** based on the code in this project. We'll focus on the **why** behind Spark's design decisions.

## Micro-Batch Processing

Structured Streaming uses **micro-batches** instead of processing events one-by-one.

1. **Trigger fires** (every 10-30 seconds)
2. **Query Kafka** for new offsets since last batch
3. **Execute DAG** (Directed Acyclic Graph):
   - **Stage 1**: Read → Filter → Watermark → Window (narrow transformations, no shuffle)
   - **Stage 2**: Shuffle for GroupBy (data moves across workers)
   - **Stage 3**: Aggregations (count, HyperLogLog sketches)
4. **Write to sinks** (console + parquet files)
5. **Update checkpoints** (save Kafka offsets + state)
6. **Cleanup old state** (beyond watermark)

**Why micro-batches?**
- Balance between throughput and latency
- Easier fault recovery than true streaming
- Can reuse batch processing optimizations

## State Management

State is stored **in-memory** for active windows. When windows close or exceed the watermark, state is cleaned up.

### State Stored for Player Activity Stream

For each active window per `game_id`:

- **Active windows and their aggregations**
- **HyperLogLog sketches** for distinct counts (approximate but memory-efficient)
- **Event counts** per window

**State Cleanup:**
- Windows beyond watermark are finalized
- State for old windows is purged
- Prevents unbounded memory growth

**Checkpoint Contains:**
- **Kafka offsets** (exactly-once semantics)
- **Window state**
- **Aggregation state**

---

### State Stored for Game Health Stream

For each `(game_id, event_type)` combination:

- **Active windows** per combination
- **Incident counts**
- **HyperLogLog sketches** for affected users

**State Cardinality:**
- Higher than Player Activity (additional dimension: `event_type`)
- Formula: `3 event types × N games × M active windows`


## Watermarking: Handling Late Data

**The Problem**: Event timestamps vs. processing time are different. Events can arrive late.

**The Solution**: Watermarking tells Spark "how long to wait for late data." It tells Spark to wait for 10 minutes for late data to arrive.

### Example

```python
.withWatermark("event_timestamp", "10 minutes")
```

This means:
- Spark maintains state for windows up to 10 minutes behind the latest event timestamp
- Events arriving more than 10 minutes late are **dropped**
- Allows windows to close and state to be cleaned up

**Without watermarking**: State grows forever (memory leak!)

## Checkpointing: Exactly-Once Semantics

Checkpointing is **CRITICAL** for fault tolerance.

### What's Stored in Checkpoint?

1. **Kafka offsets** (where we're reading from)
2. **State data** (for windowed aggregations)
3. **Metadata** (query configuration)

### Recovery Flow

If job crashes:
1. Reads checkpoint to find last processed offset
2. Restores window state
3. Continues from where it left off

**Result**: No duplicate processing, no data loss (exactly-once semantics).

```python
.option("checkpointLocation", "/opt/spark-data/checkpoints/player_activity")
```

---

## Key Spark Concepts

### 1. Why Explicit Schema?

```python
def get_event_schema():
    return StructType([
        StructField("event_id", StringType(), nullable=False),
        # ...
    ])
```

**Benefits:**
- **Performance**: Avoids schema inference (which requires scanning data)
- **Type Safety**: Prevents runtime errors
- **Evolution**: Can handle schema changes gracefully

---

### 2. Kafka Partitions → Spark Partitions

```python
# Kafka partitions map to Spark partitions!
# If Kafka topic has 8 partitions, you can have max 8 parallel readers
```

With `game-events` having 8 partitions:
- Spark can create up to 8 tasks to read in parallel
- Each worker core processes one partition
- Parallelism = min(Kafka topic partitions, Spark executor cores)
- In this setup: 2 cores available, so max 2 partitions read simultaneously

**Why this matters:**
- More partitions = more parallelism (up to a point)
- Too many partitions = overhead from task scheduling
- Too few partitions = underutilized cluster

---

### 3. Shuffle Operations

Grouping by `game_id` requires a **shuffle**:
- Data is redistributed across workers
- All events for the same `game_id` go to the same partition
- Expensive operation (network I/O, disk spills)

**Optimization**: Use `spark.sql.shuffle.partitions` to control output partitions (default: 200, we use 8).

**How to spot shuffles:**
- `groupBy()`, `join()`, `repartition()` trigger shuffles
- Look for "Exchange" in query plan (`.explain()`)
- Check "Shuffle Read/Write" in Spark UI

---

### 4. HyperLogLog for Distinct Counts

```python
approx_count_distinct("user_id")
```

**Why approximate?**
- Exact distinct count requires storing all unique IDs (memory-intensive)
- HyperLogLog uses ~1% error but constant memory (~1KB)
- Perfect for large-scale analytics

**Trade-off:**
- `countDistinct()` - Exact, but expensive (requires shuffle + storage)
- `approx_count_distinct()` - Fast, memory-efficient, 1-2% error

---

## Performance Tuning

### Adaptive Query Execution (AQE)

```python
.config("spark.sql.adaptive.enabled", "true")
```

Spark dynamically:
- Coalesces small partitions (reduces overhead)
- Handles skewed joins (prevents straggler tasks)
- Optimizes shuffle operations (chooses better join strategies)

**Enable this for production!** It auto-tunes at runtime.

---

### Trigger Intervals

```python
.trigger(processingTime="10 seconds")
```

**Trade-off:**
- **Shorter triggers**: Lower latency, more overhead (more micro-batches)
- **Longer triggers**: Higher throughput, higher latency (fewer, larger batches)

For this project: 10-30 seconds balances real-time monitoring with efficiency.

---

### Shuffle Partition Tuning

```python
.config("spark.sql.shuffle.partitions", "8")
```

**Default is 200** - way too high for small clusters!

**How to choose:**
- Rule of thumb: 2-4x the number of executor cores
- This setup: 2 cores, so we use 8 partitions
- Check Spark UI: tasks should take 100ms-few seconds each

---

## From Code to Execution

### How Your Code Becomes Tasks

1. **You write**: `events_df.groupBy("game_id").count()`
2. **Spark builds DAG**: Logical plan → Physical plan
3. **DAG broken into stages**: Separated by shuffles
4. **Stages broken into tasks**: One task per partition
5. **Tasks scheduled**: Sent to worker executors
6. **Results collected**: Aggregated back to driver

**View this in action**: Spark UI at `http://localhost:4040` (while job is running)

---

### Understanding Query Plans

```python
# See logical plan
df.explain(mode="simple")

# See physical plan
df.explain(mode="extended")

# See cost-based optimization
df.explain(mode="cost")
```

**Look for:**
- `== Physical Plan ==` section
- `Exchange` nodes (these are shuffles!)
- `Scan` nodes (how data is read)
- Estimated row counts

---

## DAG Visualization

When you run a query, Spark shows:

1. **Jobs** - One per action (`.show()`, `.write()`)
2. **Stages** - Separated by shuffles
3. **Tasks** - One per partition

**Example from this project:**

```
Job: Write player_activity to Parquet
├── Stage 0: Read from Kafka (8 tasks, one per partition)
├── Stage 1: Shuffle for groupBy (8 tasks)
└── Stage 2: Write to Parquet (8 tasks)
```

---

## Common Performance Issues

### Issue 1: Data Skew

**Symptom:** One task takes 10x longer than others

**Cause:** Uneven data distribution (e.g., one `game_id` has 80% of events)

**Solution:**
```python
# Add salt to skewed key
df.withColumn("salted_key", concat(col("game_id"), lit("_"), (rand() * 10).cast("int")))
```

---

### Issue 2: Too Many Small Files

**Symptom:** Slow reads, too many tasks

**Cause:** Writing many small Parquet files

**Solution:**
```python
# Coalesce before writing
df.coalesce(4).write.parquet(output_path)
```

---

### Issue 3: Memory Spill to Disk

**Symptom:** Shuffle operations slow, "Spill" metrics in Spark UI

**Cause:** Not enough memory for shuffle buffer

**Solution:**
```python
.config("spark.executor.memory", "4g")  # Increase from 2g
.config("spark.memory.fraction", "0.8")  # More memory for execution
```

---

## Debugging Workflow

1. **Check Spark UI** (http://localhost:4040)
   - Jobs tab: See failed stages
   - SQL tab: Query plans
   - Executors tab: Memory usage

2. **Look at logs**
   ```bash
   docker logs spark-worker
   ```

3. **Explain query plan**
   ```python
   df.explain(mode="extended")
   ```

4. **Check partition distribution**
   ```python
   df.rdd.glom().map(len).collect()  # Shows records per partition
   ```

---

## Comparing Batch vs Streaming

| Aspect | Batch | Streaming |
|--------|-------|-----------|
| **Trigger** | Manual execution | Continuous micro-batches |
| **State** | None (recompute each time) | Maintained in-memory |
| **Latency** | Minutes-hours | Seconds |
| **Fault Tolerance** | Retry entire job | Checkpoint + replay |
| **Use Case** | Historical analysis | Real-time monitoring |

**In this project:**
- **Streaming**: Player activity, game health (need real-time)
- **Batch**: Retention cohorts, weekly trends (historical)

---

## Summary: Key Takeaways

| Concept | Why It Matters |
|---------|----------------|
| **Micro-batches** | Balance latency and throughput |
| **Watermarking** | Prevent unbounded state growth |
| **Checkpointing** | Enable fault-tolerant exactly-once processing |
| **Partitioning** | Control parallelism and performance |
| **Shuffles** | Most expensive operation - minimize them |
| **AQE** | Let Spark auto-optimize at runtime |

**Next Steps:** 
- Run the pipeline and explore Spark UI
- Try `.explain()` on different queries
- Experiment with partition counts
- Monitor shuffle metrics

See [ARCHITECTURE.md](ARCHITECTURE.md) for system architecture and [QUICKSTART.md](QUICKSTART.md) to get started.
