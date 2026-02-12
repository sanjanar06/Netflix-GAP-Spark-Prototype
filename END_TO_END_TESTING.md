# Complete End-to-End Testing Guide

## 🎯 Full System Test

This guide walks you through testing the **complete Netflix Games Analytics Platform** from end to end.

---

## Prerequisites

✅ Docker and Docker Compose installed  
✅ Python 3.9+ installed  
✅ 4GB RAM available

---

## Step 1: Infrastructure Setup (5 minutes)

### Start All Services

```bash
cd /Users/sanjanareji/Documents/Projects/spark-streaming-gap/netflix-games-analytics

# Start Kafka (KRaft) + Spark cluster
docker-compose up -d

# Wait for services to initialize
sleep 30

# Verify all services are running
docker-compose ps
```

**Expected**: All services show "Up" status

### Create Kafka Topics

```bash
./setup_kafka.sh
```

**Expected**: 
```
✅ All topics created successfully!
game-events
player-sessions
...
```

### Install Python Dependencies

```bash
# Create virtual environment (if not exists)
python3 -m venv venv
source venv/bin/activate  # On Mac/Linux
# venv\Scripts\activate   # On Windows

# Install dependencies
pip install -r requirements.txt
```

**Expected**: All packages installed successfully

---

## Step 2: Generate Game Events (Ongoing)

### Terminal 1: Event Simulator

```bash
cd /Users/sanjanareji/Documents/Projects/spark-streaming-gap/netflix-games-analytics
source venv/bin/activate

# Generate events at 50/second
python scripts/game_event_simulator.py --rate 50
```

**Expected Output**:
```
📈 Events published: 500 | Rate: 50.1/s | Active sessions: 25
```

**Keep this running!** It generates the data stream.

---

## Step 3: Real-Time Stream Processing (Ongoing)

### Terminal 2: Spark Streaming

```bash
cd /Users/sanjanareji/Documents/Projects/spark-streaming-gap/netflix-games-analytics

# Run streaming job
./run_streaming.sh
```

**Expected Output**:
```
✅ ALL STREAMING QUERIES STARTED

Active Queries:
  - player_activity_console
  - game_health_console
  - player_activity_parquet
  - game_health_parquet

📊 Spark UI: http://localhost:8080
```

Every 10 seconds you should see console output with aggregations:

```
-------------------------------------------
Batch: 12
-------------------------------------------
+-------------------+-------------------+------------------------+--------------+
|window_start       |window_end         |game_id                 |active_players|
+-------------------+-------------------+------------------------+--------------+
|2024-01-15 10:30:00|2024-01-15 10:35:00|netflix_adventure_quest |35            |
```

**Keep this running!** Let it accumulate data for 5-10 minutes.

---

## Step 4: Verify Real-Time Data

### Check Parquet Output

```bash
# In Terminal 3 (new terminal)
ls -lh output/player_activity/
ls -lh output/game_health/
```

**Expected**: Parquet files growing over time

### Query the Data

```bash
# Read streaming output with Spark
docker exec -it spark-master pyspark

# In PySpark shell:
df = spark.read.parquet("/opt/spark-output/player_activity")
df.show()
df.count()
exit()
```

**Expected**: Data showing up with timestamps

---

## Step 5: Run Batch Analytics (5 minutes)

### Terminal 3: Batch Processing

```bash
cd /Users/sanjanareji/Documents/Projects/spark-streaming-gap/netflix-games-analytics

# Run all batch analytics
./run_batch.sh
```

**Expected Output**:
```
📊 CALCULATING DAU/MAU METRICS...
✅ DAU/MAU metrics calculated

🔄 CALCULATING RETENTION COHORTS...
✅ Retention cohorts calculated

👥 SEGMENTING PLAYERS BY ENGAGEMENT...
✅ Player segmentation complete

... etc
```

### Verify Batch Output

```bash
ls -lh output/analytics/
```

**Expected**: Directories for each analysis type:
- dau_mau/
- retention_cohorts/
- player_segments/
- level_progression/
- weekly_trends/

---

## Step 6: Launch Dashboard (Real-Time Visualization)

### Terminal 4: Streamlit Dashboard

```bash
cd /Users/sanjanareji/Documents/Projects/spark-streaming-gap/netflix-games-analytics
source venv/bin/activate

# Launch dashboard
streamlit run scripts/real_time_dashboard.py
```

**Expected**:
```
  You can now view your Streamlit app in your browser.

  Local URL: http://localhost:8501
  Network URL: http://192.168.x.x:8501
```

### Explore the Dashboard

Open http://localhost:8501 in your browser

**5 Pages to Explore:**

1. **📊 Real-Time Monitoring**
   - Active players gauge
   - Event volume charts
   - Per-game breakdown
   - Auto-refresh every 30s

2. **📈 Historical Trends**
   - DAU/MAU trends
   - Week-over-week growth
   - Engagement metrics

3. **👥 Player Segmentation**
   - Sunburst chart of segments
   - Engagement tier distribution
   - Events per player by tier

4. **🎯 Game Performance**
   - Level difficulty curve
   - Retention cohorts
   - Drop-off analysis

5. **⚙️ Spark Architecture**
   - Pipeline diagram
   - Component details
   - Monitoring links
   - Architecture concepts

---

## Step 7: Explore Spark UI

### Open Spark Master UI

http://localhost:8080

**What to Check:**

1. **Applications Tab**
   - Running applications
   - Completed applications

2. **Click on Streaming Application**
   - Jobs: See micro-batches
   - Stages: DAG visualization
   - Executors: Resource usage
   - SQL: Query plans

3. **Key Metrics to Note:**
   - Shuffle Read/Write (should be reasonable)
   - Task Duration (no extreme skew)
   - Memory Usage (no spill to disk ideally)

---

## Step 8: Run Architecture Notebook (Optional)

### Launch Jupyter

```bash
cd /Users/sanjanareji/Documents/Projects/spark-streaming-gap/netflix-games-analytics
jupyter notebook notebooks/spark_architecture_deep_dive.ipynb
```

**Explore:**
- Partition distribution analysis
- DAG visualization with `.explain()`
- Shuffle operation comparison
- Broadcast join optimization
- Partition skew detection

---

## Success Criteria ✅

You should observe:

- [x] Event simulator publishing ~50 events/second
- [x] Spark streaming consuming and processing events
- [x] Console showing aggregations every 10 seconds
- [x] Parquet files growing in `output/` directory
- [x] Batch analytics completing successfully
- [x] Dashboard showing real-time metrics
- [x] Spark UI showing healthy execution (no errors)
- [x] Multiple games represented in data
- [x] Checkpoints being written

---

## Architecture Learning Validation

After running the full system, you should be able to explain:

### Streaming Concepts
- [ ] How Kafka partitions map to Spark partitions
- [ ] What triggers a shuffle operation
- [ ] How watermarking handles late data
- [ ] Why checkpointing is needed
- [ ] How stateful streaming maintains window state

### Batch Concepts
- [ ] Difference between batch and stream processing
- [ ] When to use window functions
- [ ] How to optimize join operations
- [ ] What causes partition skew
- [ ] When to cache DataFrames

### Performance
- [ ] How to read execution plans (`.explain()`)
- [ ] Where to find shuffle metrics in Spark UI
- [ ] How to detect bottlenecks
- [ ] Broadcast join vs regular join tradeoffs

---

## Troubleshooting

### Issue 1: "No data in dashboard"

**Solution**: 
- Check that streaming job is running
- Wait 5-10 minutes for data to accumulate
- Verify parquet files exist in `output/`

### Issue 2: "Batch analytics fails"

**Solution**:
```bash
# Ensure streaming has generated data first
docker exec spark-master ls -la /opt/spark-output/player_activity/

# If empty, wait for streaming to run longer
```

### Issue 3: "Dashboard shows errors"

**Solution**:
- Check that paths are correct
- May need to use sample data mode initially
- Ensure pyarrow is installed

### Issue 4: "Spark job slow"

**Solution**:
- Check Spark UI for shuffle spill
- Reduce event generation rate
- Increase executor memory in docker-compose.yml

---

## Clean Up

### Stop Everything

```bash
# Stop event simulator (Ctrl+C in Terminal 1)
# Stop streaming job (Ctrl+C in Terminal 2)
# Stop batch job (if running)
# Stop dashboard (Ctrl+C in Terminal 4)

# Stop Docker services
docker-compose down
```

### Clear Data (Optional)

```bash
# Clear all generated data
rm -rf data/* output/*

# Keep docker images
docker-compose down --volumes
```

---

## Interview Preparation Checklist

After completing this end-to-end test, prepare to discuss:

### Technical Implementation
- [x] Event-driven architecture with Kafka
- [x] Spark Structured Streaming pipeline
- [x] Batch processing for analytics
- [x] Real-time dashboard visualization

### Spark Architecture
- [x] Driver/Executor model
- [x] DAG execution and Catalyst optimizer
- [x] Partitioning strategies
- [x] Shuffle minimization techniques
- [x] State management in streaming

### Netflix-Specific
- [x] Scale comparison (your project vs Netflix's 100M+ events/sec)
- [x] Why KRaft over ZooKeeper
- [x] Lambda architecture (batch + stream)
- [x] Exactly-once semantics implementation
- [x] Data lake patterns (Parquet/Iceberg)

### Problem-Solving
- [x] How you'd scale to handle 10x traffic
- [x] Debugging approach for slow queries
- [x] Handling data skew
- [x] Late-arriving data strategies
- [x] Cost optimization considerations

---

## 🎉 Congratulations!

You now have a complete, working Netflix Games Analytics Platform demonstrating:

1. **Real-time event streaming** (Kafka)
2. **Stream processing** (Spark Structured Streaming)
3. **Batch analytics** (Spark SQL with window functions)
4. **Interactive visualization** (Streamlit dashboard)
5. **Deep Spark architecture understanding**

**Time to explore the code, experiment, and prepare for your interview!** 🚀

---

## Next Steps

1. **Read the architecture docs**: `SPARK_ARCHITECTURE.md`
2. **Explore the notebook**: Learn by doing in Jupyter
3. **Experiment**: Change configurations, observe effects
4. **Practice explaining**: Walk through the architecture out loud
5. **Review interview Q&A**: In walkthrough.md

Good luck with your Netflix interview! 💪
