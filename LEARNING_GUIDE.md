# Learning Guide - Understanding the Netflix Games Analytics Platform Inside-Out

## 🎯 Learning Philosophy

This project is designed for **deep learning**, not just running code. The goal is to understand:
- **WHY** things are architected this way
- **HOW** Spark processes data internally
- **WHEN** to use specific patterns
- **WHERE** bottlenecks occur at scale

---

## 📚 Learning Path (Recommended Order)

### Phase 1: Understand the Big Picture (30 minutes)

#### 1. Start with the Architecture
Read these in order:
1. **[PROJECT_SUMMARY.md](PROJECT_SUMMARY.md)** - Quick overview
2. **[README.md](README.md)** - Netflix's production architecture vs. our prototype
3. Draw your own architecture diagram on paper

**Exercise**: Explain to yourself (out loud):
- How does data flow from event generation to dashboard?
- What's the role of each component?
- Why Kafka? Why Spark? Why Parquet?

---

### Phase 2: Infrastructure Deep Dive (1 hour)

#### 2. Study Docker Compose Setup
**File**: `docker-compose.yml`

**Key Questions to Answer**:
- [ ] Why KRaft mode instead of ZooKeeper?
- [ ] How do containers communicate (networks)?
- [ ] What volumes are mounted and why?
- [ ] What ports are exposed and for what?

**Hands-on**:
```bash
# Start infrastructure
docker-compose up -d

# Inspect each container
docker exec -it kafka-kraft bash
docker exec -it spark-master bash
docker exec -it spark-worker bash

# Check networking
docker network inspect netflix-games-analytics_netflix-analytics
```

#### 3. Understand Kafka Topics
**File**: `setup_kafka.sh`

**Key Questions**:
- [ ] Why 8 partitions for game-events?
- [ ] What's retention policy and why?
- [ ] How do partition counts affect parallelism?

**Hands-on**:
```bash
# Create topics
./setup_kafka.sh

# List topics
docker exec kafka-kraft kafka-topics.sh --list \
  --bootstrap-server localhost:9092

# Describe a topic
docker exec kafka-kraft kafka-topics.sh --describe \
  --bootstrap-server localhost:9092 --topic game-events
```

---

### Phase 3: Event Generation & Schema (1 hour)

#### 4. Study the Event Simulator
**File**: `scripts/game_event_simulator.py`

**Read in this order**:
1. Lines 1-50: Imports and data classes
2. Lines 51-100: Event generation logic
3. Lines 101-200: Session simulation
4. Lines 201-end: Kafka publishing

**Key Concepts**:
- [ ] What's the event schema?
- [ ] How are sessions tracked?
- [ ] What event types exist?
- [ ] How is Kafka producer configured?

**Hands-on**:
```python
# Run simulator with verbose output
python scripts/game_event_simulator.py --rate 10

# Consume events to see them
docker exec kafka-kraft kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic game-events \
  --from-beginning \
  --max-messages 5
```

**Experiment**:
- Modify event probabilities
- Add a new event type
- Change session duration logic

---

### Phase 4: Spark Streaming Pipeline (3 hours) ⭐ MOST IMPORTANT

#### 5. Study Spark Architecture First
**File**: `SPARK_ARCHITECTURE.md`

Read sections in order:
1. Driver vs Executors (20 min)
2. DAG Execution (30 min)
3. Partitioning (30 min)
4. Shuffle Operations (30 min)
5. State Management (20 min)
6. Checkpointing (20 min)

**After each section**, answer:
- What problem does this solve?
- How does it work internally?
- When would this be a bottleneck?

#### 6. Dissect the Streaming Code
**File**: `scripts/streaming_analytics.py`

**Read in chunks** (don't read all at once!):

**Chunk 1: Session Setup (Lines 1-60)**
```python
# Focus on:
- Spark session configuration
- Why these specific configs?
- What do shuffle partitions mean?
```

**Hands-on**:
```python
# Open PySpark shell
docker exec -it spark-master pyspark

# Experiment with configs
spark.conf.get("spark.sql.shuffle.partitions")
spark.conf.set("spark.sql.shuffle.partitions", "4")
```

**Chunk 2: Schema Definition (Lines 61-110)**
```python
# Focus on:
- Why explicit schema instead of infer?
- How does StructType work?
- Nested schema for event_data
```

**Hands-on**:
```python
from pyspark.sql.types import *

# Create sample schema
schema = StructType([
    StructField("name", StringType()),
    StructField("age", IntegerType())
])

# Understand the structure
schema.jsonValue()
```

**Chunk 3: Kafka Integration (Lines 111-160)**
```python
# Focus on:
- How Kafka partitions map to Spark partitions
- startingOffsets option
- Binary value decoding
```

**Chunk 4: Transformations (Lines 161-220)**
```python
# Focus on:
- Window function with watermark
- GroupBy and aggregations
- Narrow vs wide transformations
```

**Critical Exercise**:
```python
# For EACH transformation, ask:
1. Is this narrow or wide (shuffle)?
2. How many partitions after this?
3. What's the state being maintained?
4. How does watermark affect this?
```

**Chunk 5: Output Sinks (Lines 221-end)**
```python
# Focus on:
- Console vs Parquet sinks
- Checkpoint location
- Output modes (append, update)
```

#### 7. Run and Debug the Pipeline

**Step 1: Run with monitoring**
```bash
# Terminal 1: Generate events
python scripts/game_event_simulator.py --rate 50

# Terminal 2: Run streaming job
./run_streaming.sh

# Terminal 3: Watch logs
docker logs -f spark-master
```

**Step 2: Explore Spark UI**
1. Open http://localhost:8080
2. Click on running application
3. Navigate through:
   - Jobs → See micro-batches
   - Stages → See DAG visualization
   - SQL → See query plans
   - Executors → See resource usage

**Step 3: Use .explain()**
```python
# In the streaming_analytics.py, add before writeStream:

player_activity_stream.explain(mode="formatted")

# This shows:
# - Logical plan
# - Physical plan
# - Shuffle operations
```

**Key Questions to Answer**:
- [ ] How many stages per micro-batch?
- [ ] Where do shuffles occur?
- [ ] What's the state store size?
- [ ] Any partition skew?

---

### Phase 5: Batch Analytics (2 hours)

#### 8. Study Batch Processing Patterns
**File**: `scripts/batch_analytics.py`

**Read each function independently**:

**Function 1: DAU/MAU Calculation**
```python
def calculate_dau_mau(...)
    # Focus on:
    - Window function for rolling aggregation
    - Date arithmetic
    - GroupBy optimization
```

**Hands-on**:
```python
# In PySpark shell
from pyspark.sql.functions import *
from pyspark.sql.window import Window

# Create sample data
data = [(1, "2024-01-01"), (1, "2024-01-02"), (2, "2024-01-01")]
df = spark.createDataFrame(data, ["user_id", "date"])

# Apply window function
window_spec = Window.orderBy("date").rowsBetween(-6, 0)
df.withColumn("rolling_users", count("*").over(window_spec)).show()
```

**Function 2: Retention Cohorts**
```python
# Complex pattern: self-join for cohort analysis
# Study how min() over window finds first event
```

**Function 3: Player Segmentation**
```python
# Focus on:
- Multiple aggregations
- Case statements for bucketing
- Performance considerations
```

**Key Exercise**:
For each function, rewrite it in **pure SQL** to understand better:
```python
# Original DataFrame API
df.groupBy("game_id").agg(count("*"))

# Equivalent SQL
df.createOrReplaceTempView("events")
spark.sql("SELECT game_id, COUNT(*) FROM events GROUP BY game_id")
```

---

### Phase 6: Interactive Exploration (2 hours)

#### 9. Work Through the Jupyter Notebook
**File**: `notebooks/spark_architecture_deep_dive.ipynb`

**Don't just run cells** - Experiment!

For each concept:
1. Run the provided code
2. Modify it
3. Observe the difference
4. Check `.explain()` output

**Example Experiments**:
```python
# Original
df.repartition(8, "game_id")

# Experiment 1: More partitions
df.repartition(16, "game_id")
# Q: How does this affect task count?

# Experiment 2: Different key
df.repartition(8, "user_id")
# Q: How does partition distribution change?

# Experiment 3: Compare execution plans
df.repartition(8, "game_id").explain()
df.coalesce(8).explain()
# Q: What's the difference?
```

---

### Phase 7: Dashboard & Visualization (1 hour)

#### 10. Understand the Dashboard
**File**: `scripts/real_time_dashboard.py`

**Focus areas**:
1. **Data loading** (lines 70-110): How does it read Parquet?
2. **Caching** (@st.cache_data): Why cache and when to invalidate?
3. **Page structure**: How are pages organized?
4. **Plotly charts**: How to create interactive visualizations?

**Refactoring Ideas**:
- Add new metrics
- Change visualization types
- Add filtering/drill-downs
- Implement real-time updates

---

## 🔧 Hands-On Refactoring Exercises

### Exercise 1: Add a New Metric
**Goal**: Track "revenue per player" in streaming pipeline

**Steps**:
1. Modify event simulator to include purchase_amount
2. Update streaming analytics to calculate revenue
3. Add to dashboard

**What you'll learn**:
- End-to-end data flow
- Schema evolution
- Aggregation patterns

### Exercise 2: Optimize for Skewed Data
**Goal**: Handle when one game_id has 10x more events

**Steps**:
1. Modify simulator to create skew
2. Observe imbalanced partitions in Spark UI
3. Implement salting technique
4. Compare performance

**What you'll learn**:
- Partition skew detection
- Salting pattern
- Performance tuning

### Exercise 3: Change Partitioning Strategy
**Goal**: Partition by user_id instead of game_id

**Steps**:
1. Modify Kafka topic partitioning
2. Update Spark repartition logic
3. Observe query performance differences

**What you'll learn**:
- Partitioning tradeoffs
- How partition key affects aggregations

### Exercise 4: Add Late Data Simulation
**Goal**: Understand watermarking better

**Steps**:
1. Modify simulator to send events with old timestamps
2. Observe behavior with/without watermark
3. Tune watermark duration

**What you'll learn**:
- Late data handling
- Watermark mechanics
- State management

---

## 📖 Conceptual Deep Dives

### Concept 1: Why Micro-Batches?

**Study**:
- Read about Spark Structured Streaming vs Flink
- Understand latency vs throughput tradeoffs
- When to use each

**Resources**:
- Spark docs on continuous processing
- Netflix blog on Flink usage

### Concept 2: Exactly-Once Semantics

**Study**:
- How Kafka transactions work
- What checkpointing guarantees
- Idempotent writes pattern

**Exercise**:
- Cause a streaming job failure
- Observe checkpoint recovery
- Verify no duplicate data

### Concept 3: Catalyst Optimizer

**Study**:
- Logical plan optimization
- Physical plan generation
- Adaptive Query Execution

**Exercise**:
```python
# Compare plans
df.filter(...).select(...)explain()
df.select(...).filter(...).explain()
# Are they the same after optimization?
```

---

## 🎯 Mastery Checklist

After working through this guide, you should be able to:

### Architecture
- [ ] Draw the complete system architecture from memory
- [ ] Explain each component's role and why it's needed
- [ ] Identify bottlenecks and propose solutions

### Spark Internals
- [ ] Explain how a DataFrame operation becomes tasks
- [ ] Identify when shuffles occur by reading code
- [ ] Read and understand execution plans
- [ ] Tune Spark configurations for different workloads

### Kafka
- [ ] Explain how partitions enable parallelism
- [ ] Design partition strategies for different use cases
- [ ] Understand producer/consumer semantics

### Performance
- [ ] Use Spark UI to debug slow jobs
- [ ] Identify and fix partition skew
- [ ] Optimize shuffle operations
- [ ] Choose appropriate caching strategies

### Interview Readiness
- [ ] Walk through the project architecture confidently
- [ ] Discuss scaling to Netflix-level traffic
- [ ] Explain design decisions and tradeoffs
- [ ] Answer "how would you handle X?" questions

---

## 🚀 Your Refactoring Path

### Phase 1: Understand (You are here!)
- Study existing code
- Run everything end-to-end
- Ask "why" for every design decision

### Phase 2: Modify
- Change configurations
- Add small features
- Fix bugs you introduce intentionally

### Phase 3: Extend
- Add new event types
- Implement new aggregations
- Create new visualizations

### Phase 4: Redesign
- Change partitioning strategies
- Try different storage formats (Iceberg?)
- Experiment with alternative tools (Flink?)

### Phase 5: Scale
- Simulate high volume
- Add more workers
- Measure performance impact

---

## 💡 Pro Tips for Deep Learning

1. **Don't just read code - run it with modifications**
   - Change one thing at a time
   - Observe the effect
   - Understand why

2. **Use `.explain()` liberally**
   ```python
   # Before every writeStream or action
   df.explain(mode="cost")  # See actual costs
   ```

3. **Check Spark UI after every run**
   - Jobs → What triggered this?
   - Stages → Where did it shuffle?
   - Tasks → Any skew?

4. **Keep a learning journal**
   - Document "aha!" moments
   - Note confusions and later resolutions
   - Track performance numbers

5. **Teach someone else**
   - Best way to solidify understanding
   - Exposes gaps in your knowledge

---

## 📚 Additional Resources

### Must-Read Documentation
- [Spark Structured Streaming Guide](https://spark.apache.org/docs/latest/structured-streaming-programming-guide.html)
- [Kafka Documentation](https://kafka.apache.org/documentation/)
- [Spark Performance Tuning](https://spark.apache.org/docs/latest/sql-performance-tuning.html)

### Netflix Engineering Blogs
- Search for "Data Mesh at Netflix"
- "Real-Time Distributed Graph at Netflix"
- "Streaming at Netflix Scale"

### Books (if you want to go deeper)
- "Spark: The Definitive Guide" by Chambers & Zaharia
- "Kafka: The Definitive Guide" by Narkhede et al.

---

## ✅ Next Steps

1. **Start with Phase 1** - Get the big picture
2. **Spend most time on Phase 4** - Spark streaming is the core
3. **Do the hands-on exercises** - Don't skip these!
4. **Refactor something** - Make it yours
5. **Prepare your story** - Practice explaining it

---

**Remember**: The goal isn't to memorize code, it's to **deeply understand distributed data systems**. This project is your playground - break it, fix it, improve it!

Good luck! 🚀
