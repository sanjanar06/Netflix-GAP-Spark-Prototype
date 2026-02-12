# Quick Start Guide - Netflix Games Analytics Platform

## 🎯 Phase 1: Infrastructure Setup ✅

You've completed the setup! Here's what you have:

### Files Created:
- ✅ `docker-compose.yml` - Kafka (KRaft mode) + Spark cluster
- ✅ `requirements.txt` - Python dependencies
- ✅ `setup_kafka.sh` - Topic creation script
- ✅ `README.md` - Full documentation
- ✅ `scripts/game_event_simulator.py` - Event generator

---

## 🚀 Let's Test It! (Step-by-Step)

### Step 1: Start the Infrastructure

```bash
# Make sure you're in the project directory
cd /Users/sanjanareji/Documents/Projects/spark-streaming-gap/netflix-games-analytics

# Start Kafka and Spark
docker-compose up -d

# Check that services are running (wait 30 seconds first)
docker-compose ps
```

Expected output: kafka-kraft, spark-master, and spark-worker should be "Up"

### Step 2: Create Kafka Topics

```bash
# Run the setup script
./setup_kafka.sh
```

Expected output: Topics created successfully

### Step 3: Install Python Dependencies

```bash
# Create virtual environment (if you haven't already)
python3 -m venv venv
source venv/bin/activate  # On Mac/Linux

# Install dependencies
pip install -r requirements.txt
```

### Step 4: Test Event Generation

```bash
# Generate 100 events (just to test)
python scripts/game_event_simulator.py --rate 10 --duration 10
```

Expected output: You should see events being published to Kafka!

### Step 5: Verify Events in Kafka

```bash
# Read the latest events from Kafka
docker exec kafka-kraft kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic game-events \
  --from-beginning \
  --max-messages 5
```

You should see JSON events printed to the console!

---

## ✨ What's Next?

After you've tested the above, we'll build:

**Phase 2**: Spark Streaming Pipeline
- Real-time event processing
- Player activity tracking
- Game health monitoring

**Phase 3**: Batch Analytics
- Historical trend analysis
- Player segmentation
- DAU/MAU calculations

**Phase 4**: Dashboard
- Real-time metrics visualization
- Interactive analytics

---

## 🎓 Interview Tips

While testing, pay attention to:
1. **How Kafka partitions work** - Check partition assignment
2. **Event ordering** - Notice events from same session_id stay in order
3. **Throughput** - Try different event rates
4. **KRaft benefits** - No ZooKeeper = simpler architecture

---

Try it out and let me know when you're ready for Phase 2! 🚀
