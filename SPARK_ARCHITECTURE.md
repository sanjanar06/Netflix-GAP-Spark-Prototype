# Spark Architecture Guide - Netflix Games Analytics

## 🎯 Purpose

This document explains Spark's internal architecture through the lens of our Netflix Games Analytics prototype. **Focus on understanding the "why" behind Spark's design** - critical for Netflix interviews!

---

## 1. Spark Execution Model: Driver & Executors

### Architecture Overview

```
┌─────────────────────────────────────────────────────────────┐
│                         DRIVER                              │
│  ┌─────────────┐         ┌──────────────┐                 │
│  │ Your Code   │────────▶│ DAG Scheduler│                 │
│  │ (Python)    │         │              │                 │
│  └─────────────┘         └───────┬──────┘                 │
│         │                        │                         │
│         │                        ▼                         │
│         │              ┌──────────────────┐                │
│         │              │  Task Scheduler  │                │
│         │              │  (Assigns Tasks) │                │
│         │              └────────┬─────────┘                │
└─────────┼───────────────────────┼──────────────────────────┘
          │                       │
          │         ┌─────────────┴────────────┐
          │         │                          │
          ▼         ▼                          ▼
    ┌──────────┐  ┌──────────┐           ┌──────────┐
    │Executor 1│  │Executor 2│    ...    │Executor N│
    │ Task 1   │  │ Task 3   │           │ Task N   │
    │ Task 2   │  │ Task 4   │           │          │
    └──────────┘  └──────────┘           └──────────┘
```

### Driver Responsibilities

1. **Converts transformations to DAG**
   - Analyzes your DataFrame operations
   - Creates a logical plan
   - Optimizes it (Catalyst optimizer)
   - Converts to physical plan

2. **Divides work into stages and tasks**
   - Stage = Set of tasks that can run together
   - Stage boundaries = Shuffle operations
   - Task = Unit of work on one partition

3. **Schedules tasks on executors**
   - Data locality optimization
   - Fair scheduling between jobs
   - Speculative execution for stragglers

4. **Collects results**
   - Aggregates final results
   - Handles failures and retries

### Executor Responsibilities

1. **Execute tasks** assigned by driver
2. **Store data** in memory/disk
3. **Report progress** back to driver
4. **Provide local storage** for shuffle data

### In Our Setup

```python
# From docker-compose.yml
spark-master:    # Contains the Driver (when job runs)
spark-worker:    # 1 Executor with 2 cores
  - 2GB memory
  - 2 CPU cores
  - Can run 2 tasks in parallel
```

**Interview Question**: *"How would you scale this to handle 1M events/second?"*

**Answer**: 
- Add more worker nodes (horizontal scaling)
- Each worker adds executors
- More executors = more parallel tasks
- Also increase Kafka partitions to match parallelism

---

## 2. DAG (Directed Acyclic Graph) Execution

### What is a DAG?

Every Spark job is converted into a DAG:
- **Nodes** = Transformations (map, filter, groupBy)
- **Edges** = Data dependencies
- **Acyclic** = No loops (ensures termination)

### Example from Our Streaming Pipeline

```python
# Your code:
events_df \
    .filter(col("event_type") == "level_completed") \
    .groupBy("game_id") \
    .agg(count("*"))
```

**Converts to DAG:**
```
Read Kafka
    ↓
Parse JSON (from_json)
    ↓
Filter (event_type = 'level_completed')
    ↓
Exchange (SHUFFLE by game_id)
    ↓
HashAggregate (count per game_id)
    ↓
Write Output
```

### Stages vs Tasks

**Stage Boundary = Shuffle**

```
Stage 1:          Stage 2:
┌──────────┐     ┌──────────┐
│ Read     │     │ Aggregate│
│ Parse    │     │          │
│ Filter   │────▶│          │
└──────────┘     └──────────┘
   (Shuffle happens here)
```

**Each stage has multiple tasks** (one per partition):

```
Stage 1 with 4 partitions:
├─ Task 1: Read partition 0, filter
├─ Task 2: Read partition 1, filter
├─ Task 3: Read partition 2, filter
└─ Task 4: Read partition 3, filter

(Shuffle redistributes data)

Stage 2 with 4 partitions:
├─ Task 5: Aggregate partition 0
├─ Task 6: Aggregate partition 1
├─ Task 7: Aggregate partition 2
└─ Task 8: Aggregate partition 3
```

### Viewing the DAG

```python
# In your code:
df.explain(mode="formatted")  # See the plan

# In Spark UI:
# http://localhost:8080 → Click on job → See DAG visualization
```

**Interview Tip**: Always mention that you check `explain()` to understand execution plans!

---

## 3. Partitioning: The Key to Parallelism

### Core Concept

**1 Partition = 1 Task = 1 Thread**

```
DataFrame with 8 partitions on 2-core executor:

Batch 1:
Core 1: Process Partition 0
Core 2: Process Partition 1

Batch 2:
Core 1: Process Partition 2
Core 2: Process Partition 3

... continues until all 8 partitions processed
```

### Partitioning Strategies

#### 1. Hash Partitioning (Default for groupBy)

```python
df.repartition(4, "game_id")

# How it works:
# partition_id = hash(game_id) % 4

# All events for same game_id go to same partition
# Good for groupBy("game_id") - no need to shuffle!
```

#### 2. Range Partitioning (for sorted data)

```python
df.repartitionByRange(4, col("timestamp"))

# Partitions have sorted ranges
# Partition 0: timestamps 00:00-06:00
# Partition 1: timestamps 06:00-12:00
# etc.
```

#### 3. Random Partitioning

```python
df.repartition(4)  # No column specified

# Evenly distributes data randomly
# Use when you don't have a good key
```

### Kafka → Spark Partition Mapping

```
Kafka Topic: game-events (8 partitions)
    ↓ (1:1 mapping)
Spark DataFrame: 8 initial partitions

Each Spark task reads from one Kafka partition
Maintains ordering within partition!
```

**Critical Interview Point**: Spark parallelism is initially limited by source partitions!

### Partition Count Guidelines

```python
# Rule of thumb from Netflix/Databricks:
num_partitions = 2 to 4 × num_cores

# Our setup: 2 cores → 4-8 partitions ideal
# Too few: Underutilized cluster
# Too many: Scheduling overhead
```

---

## 4. Shuffle Operations: The Performance Killer

### What is a Shuffle?

**Shuffle = Network I/O** to redistribute data across partitions

```
Before Shuffle:          After Shuffle:
Partition 0:             Partition 0:
  game_a: [1, 2]    →      game_a: [1, 2, 5, 7]
  game_b: [3, 4]        
                         Partition 1:
Partition 1:               game_b: [3, 4, 6, 8]
  game_a: [5, 6]    →
  game_b: [7, 8]

Data moved across network to group by game_id
```

### Operations That Cause Shuffle

```python
# SHUFFLE operations (expensive):
df.groupBy("key")         # Redistribute by key
df.join(other_df, "key")  # Shuffle both DataFrames
df.distinct()             # Find duplicates across all data
df.repartition(10)        # Change partition count
df.orderBy("col")         # Global sort
df.dropDuplicates()       # Check all partitions

# NO SHUFFLE (cheap):
df.filter(...)            # Each partition independently
df.select(...)            # Just columns
df.map(...)               # Row-by-row transformation
df.coalesce(5)            # Reduce partitions (no full shuffle)
```

### Shuffle Metrics to Monitor

In Spark UI (`http://localhost:8080`):

```
Shuffle Read:  X GB    ← Data received from other tasks
Shuffle Write: Y GB    ← Data sent to other tasks
Shuffle Spill (Memory): Z GB  ← Spilled to disk (bad!)
Shuffle Spill (Disk): W GB    ← Very bad!
```

### Optimizing Shuffles

#### 1. Broadcast Join (Small + Large table)

```python
# Bad: Shuffle both tables
large_df.join(small_df, "key")

# Good: Broadcast small table to all executors
large_df.join(broadcast(small_df), "key")

# Netflix uses this extensively!
# Broadcast threshold: spark.sql.autoBroadcastJoinThreshold = 10MB
```

#### 2. Pre-partition Before Multiple Operations

```python
# Bad: Shuffle twice
df.groupBy("game_id").count()
df.groupBy("game_id").sum("score")

# Good: Partition once, reuse
partitioned = df.repartition("game_id").cache()
partitioned.groupBy("game_id").count()
partitioned.groupBy("game_id").sum("score")
```

#### 3. Reduce Data Early

```python
# Bad: Shuffle all data, then filter
df.groupBy("key").sum("value").filter(col("sum") > 1000)

# Good: Filter before shuffle
df.filter(col("value") > 0).groupBy("key").sum("value")
# Predicate pushdown does this automatically sometimes!
```

---

## 5. State Management in Streaming

### Stateful vs Stateless

**Stateless**: Each batch is independent
```python
# Just filters and maps - no state needed
events.filter(col("event_type") == "crash")
```

**Stateful**: Must remember data across batches
```python
# Windowed aggregations - must track all windows
events.groupBy(window("timestamp", "5 minutes")).count()
```

### How Spark Manages State

```
Batch 1 (00:00-00:05):
  Window [00:00-00:05]: 100 events
  → Save to state store

Batch 2 (00:05-00:10):
  Window [00:00-00:05]: 50 more events (late data!)
  → Read from state store, update
  Window [00:05-00:10]: 200 events
  → Save to state store

State Store: Distributed key-value store (RocksDB-like)
```

### Watermarking

**Problem**: How long to keep state for old windows?

**Solution**: Watermark = "Discard data older than this"

```python
events \
    .withWatermark("event_timestamp", "10 minutes") \
    .groupBy(window("event_timestamp", "5 minutes"))
```

**Meaning**:
- Current max timestamp = 12:30
- Watermark = 12:30 - 10 min = 12:20
- Discard events with timestamp < 12:20
- Windows before 12:20 are finalized (no more updates)

**Netflix Scale**: With billions of events, can't keep state forever!

---

## 6. Checkpointing: Fault Tolerance

### What's in a Checkpoint?

```
checkpoint_dir/
├── commits/         ← Completed batch IDs
├── metadata/        ← Query configuration
├── offsets/         ← Kafka offsets per batch
├── sources/         ← Source configurations
└── state/           ← Window state data
    ├── 0/           ← Partition 0 state
    ├── 1/           ← Partition 1 state
    └── ...
```

### Exactly-Once Semantics

```
1. Read batch from Kafka (offsets 1000-2000)
2. Process data
3. Write output
4. Commit offsets to checkpoint
5. ✅ Batch complete

If crash happens:
- Read last committed offsets from checkpoint
- Restart from there
- Idempotent writes ensure no duplicates
```

**Netflix Requirement**: Exactly-once is critical for financial data (purchases, ads)

### Checkpoint Recovery

```python
# Start streaming query
query = df.writeStream \
    .option("checkpointLocation", "/checkpoints/my_query") \
    .start()

# If job crashes and restarts:
# - Reads checkpoint
# - Finds last processed offset: 5000
# - Continues from offset 5001
# - Restores window state

# No data loss, no duplicates!
```

---

## 7. Performance Tuning Checklist

### Configuration Tuning

```python
spark.conf.set("spark.sql.shuffle.partitions", "8")
# Too high: Small tasks, scheduling overhead
# Too low: Large tasks, memory pressure
# Rule: 2-4x number of cores

spark.conf.set("spark.sql.adaptive.enabled", "true")
# Let Spark optimize during execution

spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
# Merge small partitions after shuffle

spark.conf.set("spark.default.parallelism", "8")
# For RDD operations (DataFrames use shuffle.partitions)
```

### Memory Tuning

```python
# Executor memory split:
# 60% Execution (shuffles, sorts, joins)
# 40% Storage (cached DataFrames)

# If you see spill to disk:
spark.conf.set("spark.executor.memory", "4g")  # Increase memory
spark.conf.set("spark.sql.shuffle.partitions", "16")  # Or more partitions
```

### When to Use `.cache()`

```python
# Good use case:
base_df = spark.read.parquet("data/")
cached = base_df.filter(...).cache()

result1 = cached.groupBy("col1").count()
result2 = cached.groupBy("col2").sum("value")
result3 = cached.orderBy("col3")
# Reused 3 times - caching saves recomputation

# Bad use case:
df.cache().groupBy("col").count()  # Only used once, waste of memory
```

---

## 🎓 Interview Questions & Answers

### Q1: "Our Spark job is slow. How do you debug it?"

**Answer**:
1. Check Spark UI for bottlenecks
2. Look for shuffle size - is it huge?
3. Check task duration - is there skew?
4. Look at DAG - are there unnecessary shuffles?
5. Check for spill to disk - memory issues?
6. Use `.explain()` to see execution plan

### Q2: "What's the difference between `repartition()` and `coalesce()`?"

**Answer**:
- `repartition()`: Full shuffle, can increase or decrease partitions
- `coalesce()`: No shuffle (just merges), can only decrease
- Use `coalesce()` when reducing partitions to save shuffle cost

### Q3: "How does Spark achieve fault tolerance in streaming?"

**Answer**:
1. Checkpointing: Saves processed offsets and state
2. If crash: Restart from last checkpoint
3. Idempotent writes: Same data → same result
4. Kafka offset management: Exactly-once semantics
5. State store replication: Prevent state loss

### Q4: "When would you use Spark vs Flink?"

**Answer** (Netflix uses both!):
- **Spark**: Batch processing, micro-batch streaming, SQL analytics, ML
- **Flink**: True streaming (lower latency), complex event processing, state management
- Netflix uses Flink for ultra-low-latency pipelines, Spark for analytics

### Q5: "How would you handle a hot key in groupBy?"

**Answer**:
1. **Salting**: Add random suffix to key, distribute load
2. **Two-phase aggregation**: Pre-aggregate locally, then global
3. **Adaptive Query Execution**: Let Spark handle it automatically
4. **Separate handling**: Process hot keys differently

---

## 🚀 Next Steps

1. **Run the streaming pipeline**: `./run_streaming.sh`
2. **Explore the Jupyter notebook**: `notebooks/spark_architecture_deep_dive.ipynb`
3. **Check Spark UI**: `http://localhost:8080`
4. **Read execution plans**: Use `.explain()` liberally
5. **Monitor metrics**: Watch shuffle read/write sizes

**Remember**: Understanding *why* Spark does things this way is more valuable than memorizing syntax!
