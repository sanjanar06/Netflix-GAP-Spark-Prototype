# Spark Streaming Pipeline - Troubleshooting Guide

This document chronicles all the issues encountered while setting up the Spark Structured Streaming pipeline and how they were resolved.

---

## Issue #1: Kafka Permission Errors in Docker Containers

### **Symptom**
```bash
ERROR: Could not install packages due to an OSError: [Errno 13] Permission denied
```

### **Root Cause**
The `pip install` commands in `run_streaming.sh` were running as the default `spark` user, which didn't have write permissions to install Python packages.

### **Solution**
Added `-u root` flag to docker exec commands:
```bash
# Before:
docker exec spark-master pip install kafka-python

# After:
docker exec -u root spark-master pip install kafka-python
```

### **Files Modified**
- `run_streaming.sh` (lines 21-24)

---

## Issue #2: Spark Submit Command Not Found

### **Symptom**
```bash
OCI runtime exec failed: exec: "spark-submit": executable file not found in $PATH
```

### **Root Cause**
The `spark-submit` command wasn't in the default `PATH` inside the Docker container.

### **Solution**
Use the full path to spark-submit:
```bash
# Before:
docker exec spark-master spark-submit ...

# After:
docker exec spark-master /opt/spark/bin/spark-submit ...
```

### **Files Modified**
- `run_streaming.sh` (line 41)

---

## Issue #3: Ivy Cache Permission Errors

### **Symptom**
```bash
Exception in thread "main" java.io.FileNotFoundException: /home/spark/.ivy2/cache/resolved-org.apache.spark-spark-submit-parent-*.xml (No such file or directory)
```

### **Root Cause**
Spark was trying to download Maven dependencies (Kafka connector JARs) but couldn't create cache directories as a non-root user.

### **Solution**
Run `spark-submit` as root user:
```bash
docker exec -u root spark-master /opt/spark/bin/spark-submit ...
```

### **Files Modified**
- `run_streaming.sh` (line 41)

---

## Issue #4: Distinct Aggregations Not Supported in Streaming

### **Symptom**
```python
pyspark.errors.exceptions.captured.AnalysisException: Distinct aggregations are not supported on streaming DataFrames/Datasets. Consider using approx_count_distinct() instead.
```

### **Root Cause**
Spark Structured Streaming cannot maintain exact distinct counts in unbounded streams due to memory constraints. The code was using `countDistinct()`.

### **Solution**
Replace `countDistinct()` with `approx_count_distinct()` which uses HyperLogLog algorithm:

```python
# Before:
.agg(
    countDistinct("user_id").alias("active_players"),
    countDistinct("session_id").alias("active_sessions")
)

# After:
.agg(
    approx_count_distinct("user_id").alias("active_players"),
    approx_count_distinct("session_id").alias("active_sessions")
)
```

### **Why Approximate Counts?**
- **Exact counts** require maintaining state for every unique value (unbounded memory)
- **Approximate counts** use HyperLogLog with ~2% error rate and constant memory (configurable precision)
- Perfect for streaming analytics where slight inaccuracy is acceptable

### **Files Modified**
- `scripts/streaming_analytics.py` (lines 191, 193, 245)
- Added import: `from pyspark.sql.functions import approx_count_distinct`

---

## Issue #5: Port 4040 Not Accessible

### **Symptom**
Trying to access `http://localhost:4040` (Spark Application UI) resulted in "connection refused" error.

### **Root Cause**
The Spark Application UI runs on port 4040 inside the container, but this port wasn't mapped to the host machine.

### **Solution**
Add port mapping to `docker-compose.yml`:

```yaml
spark-master:
  ports:
    - "8080:8080"  # Spark Master Web UI
    - "7077:7077"  # Spark Master Port
    - "4040:4040"  # Spark Application UI (ADDED)
```

### **Files Modified**
- `docker-compose.yml` (line 56)

### **UI Access Guide**
| Port | UI | Purpose |
|------|-----|---------|
| 8080 | Spark Master UI | Cluster overview, workers, applications |
| 4040 | Spark Application UI | Jobs, stages, DAGs, **Structured Streaming** metrics |
| 8081 | Spark Worker UI | Worker-specific metrics |

---

## Issue #6: Kafka Connection Failures from Spark (THE BIG ONE!)

### **Symptom**
```bash
WARN NetworkClient: [AdminClient clientId=adminclient-1] Connection to node 1 (localhost/127.0.0.1:9092) could not be established. Broker may not be available.
org.apache.kafka.common.errors.TimeoutException: Timed out waiting for a node assignment.
```

### **Root Cause - The Two-Step Kafka Connection Problem**

Kafka connections work in **two steps**:

```
Step 1: Bootstrap Connection
Client connects to: kafka:9092 ✅

Step 2: Metadata Response
Kafka says: "Actually, reconnect to localhost:9092" 
(from KAFKA_ADVERTISED_LISTENERS)

Step 3: Client Reconnects
Spark tries: localhost:9092 ❌ FAILS!
```

**Why it fails**: Inside the Spark container, `localhost` means the Spark container itself, not the Kafka container!

### **The Diagnosis Process**

1. **Verified Kafka was running**:
   ```bash
   docker logs kafka-kraft
   # Output: "Kafka Server started"
   ```

2. **Verified Kafka had data**:
   ```bash
   docker exec kafka-kraft /opt/kafka/bin/kafka-console-consumer.sh \
     --bootstrap-server localhost:9092 \
     --topic game-events --from-beginning --max-messages 3
   # Output: Successfully read 3 messages ✅
   ```

3. **Verified Docker networking**:
   ```bash
   docker network inspect netflix-games-analytics_netflix-analytics
   # Output: All containers on same network ✅
   ```

4. **Key Insight**: The error said `localhost/127.0.0.1:9092` even though our code used `kafka:9092`!

This meant Kafka was **advertising** the wrong address in its metadata.

### **Solution**
Changed Kafka's advertised listener configuration:

```yaml
# Before (WRONG):
environment:
  KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092

# After (CORRECT):
environment:
  KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:9092
```

### **Why This Works**

```
Step 1: Bootstrap Connection
Spark connects to: kafka:9092 ✅

Step 2: Metadata Response
Kafka says: "Reconnect to kafka:9092" ✅

Step 3: Client Reconnects
Spark connects to: kafka:9092 ✅ SUCCESS!
```

Docker's internal DNS resolves `kafka` to the Kafka container's IP from within any container on the same network.

### **Files Modified**
- `docker-compose.yml` (line 18)

### **Important Note**
This is why different tools worked differently:
- **Python simulator** (host machine): Uses `localhost:9092` ✅ Works
- **Bash scripts with docker exec**: Use `kafka:9092` ✅ Works
- **Spark code**: Uses `kafka:9092` for bootstrap ✅ Works
- **Kafka advertising**: Was returning `localhost:9092` ❌ Broke reconnection!

---

## Issue #7: Kafka Healthcheck Failures

### **Symptom**
```bash
docker ps
# Output: kafka-kraft (unhealthy)
```

### **Root Cause**
The healthcheck command in `docker-compose.yml` was using incorrect path to Kafka scripts.

### **Solution**
```yaml
# Before:
healthcheck:
  test: ["CMD-SHELL", "kafka-broker-api-versions.sh --bootstrap-server localhost:9092"]

# After:
healthcheck:
  test: ["CMD-SHELL", "/opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server localhost:9092"]
```

### **Files Modified**
- `docker-compose.yml` (line 40)
- `run_streaming.sh` (line 23) - also updated the wait-for-kafka check

---

## Complete Fix Summary

### **Files Modified**

1. **`docker-compose.yml`**
   - Added port 4040 mapping for Application UI
   - Changed `KAFKA_ADVERTISED_LISTENERS` from `localhost:9092` to `kafka:9092`
   - Fixed healthcheck script path

2. **`run_streaming.sh`**
   - Added `-u root` to all docker exec commands
   - Used full path `/opt/spark/bin/spark-submit`
   - Added Kafka readiness check with correct script path

3. **`scripts/streaming_analytics.py`**
   - Replaced `countDistinct()` with `approx_count_distinct()`
   - Added `approx_count_distinct` to imports

### **Commands to Restart After Fixes**

```bash
# 1. Restart Docker Compose (for docker-compose.yml changes)
docker-compose down
docker-compose up -d

# 2. Wait for Kafka to be ready
sleep 20

# 3. Set up Kafka topics
bash setup_kafka.sh

# 4. Start game simulator (separate terminal)
source venv/bin/activate
python scripts/game_event_simulator.py --rate 50

# 5. Start Spark streaming job
bash run_streaming.sh
```

---

## Key Learnings

### **1. Kafka Advertised Listeners in Docker**
Always set `KAFKA_ADVERTISED_LISTENERS` to the **Docker service name**, not `localhost`, when running in containers.

### **2. Spark Streaming Aggregations**
- Exact distinct counts: NOT supported (unbounded memory)
- Approximate distinct counts: Supported with `approx_count_distinct()`
- Use `--packages` to download Kafka connector JARs at runtime

### **3. Docker Networking**
- Containers on same network can resolve each other by service name
- `localhost` inside a container means that specific container
- Always use service names for inter-container communication

### **4. Debugging Strategy**
1. Test each component independently (Kafka, Spark, simulator)
2. Check Docker logs: `docker logs <container-name>`
3. Verify networking: `docker network inspect <network-name>`
4. Look for discrepancies between what you configured and what logs show

### **5. Port Mapping**
Expose all necessary ports in `docker-compose.yml` for monitoring:
- 8080: Cluster overview
- 4040: Detailed job/streaming metrics
- 8081: Worker metrics

---

## Monitoring Your Pipeline

### **Access Points**

| URL | Description |
|-----|-------------|
| http://localhost:8080 | Spark Master UI - cluster overview |
| http://localhost:4040 | Spark Application UI - jobs, stages, DAGs |
| http://localhost:4040/StreamingQuery/ | **Structured Streaming tab** - most important for streaming! |

### **What to Monitor in Structured Streaming Tab**

- **Input Rate**: Events/second from Kafka
- **Processing Rate**: Events/second processed by Spark
- **Batch Duration**: Time to process each micro-batch
- **Watermark**: Current watermark value for late data handling
- **State Store**: Memory used for stateful operations

### **Healthy Pipeline Indicators**

✅ Processing rate ≥ Input rate (no backlog building up)
✅ Batch duration < trigger interval (can keep up with data)
✅ No exceptions in logs
✅ Watermark advancing (time moving forward)

---

## Common Troubleshooting Commands

```bash
# Check container status
docker ps

# View container logs
docker logs kafka-kraft
docker logs spark-master
docker logs spark-worker

# Check if Kafka is accepting connections
docker exec kafka-kraft /opt/kafka/bin/kafka-broker-api-versions.sh \
  --bootstrap-server localhost:9092

# List Kafka topics
docker exec kafka-kraft /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --list

# Consume from a topic to verify data
docker exec kafka-kraft /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic game-events --from-beginning --max-messages 5

# Check Docker network
docker network inspect netflix-games-analytics_netflix-analytics

# Restart everything
docker-compose down
docker-compose up -d
```

---

## Success!

After all these fixes, the pipeline runs successfully with:
- ✅ Game simulator publishing ~40 events/second
- ✅ Spark consuming from Kafka
- ✅ Two streaming queries running (player activity + game health)
- ✅ Windowed aggregations with watermarking
- ✅ Console and Parquet outputs working
- ✅ Web UI accessible for monitoring

**Total debugging time**: ~2 hours
**Root cause**: Single configuration line in docker-compose.yml!
