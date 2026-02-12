# Spark Streaming Pipeline Visualization

## Purpose of `streaming_analytics.py`

This file implements a **real-time analytics pipeline** using Spark Structured Streaming to process game events from Kafka and generate two types of analytics:

1. **Player Activity Metrics**: Real-time player counts, sessions, and engagement per game
2. **Game Health Monitoring**: Crash detection, latency issues, and FPS problems

The pipeline demonstrates core Spark Streaming concepts including micro-batch processing, windowed aggregations, watermarking, stateful operations, and exactly-once semantics.

---

## Complete Pipeline Architecture

```mermaid
flowchart TB
    subgraph "Data Source"
        Kafka["🔴 Kafka Topic: game-events<br/>8 partitions<br/>JSON messages"]
    end

    subgraph "Spark Driver"
        Driver["🧠 Driver Process<br/>- Builds DAG<br/>- Schedules tasks<br/>- Manages state"]
    end

    subgraph "Spark Executor Worker"
        Executor["⚙️ Executor Process<br/>2 cores, 2GB RAM<br/>Processes 2 tasks in parallel"]
    end

    subgraph "Stage 1: Ingestion Narrow Transformations"
        Read["📥 readStream kafka<br/>Creates 8 initial partitions<br/>1:1 mapping with Kafka"]
        Parse["🔄 Parse JSON<br/>from_json with explicit schema<br/>Add event_timestamp<br/>Add processing_time<br/>(Narrow - no shuffle)"]
    end

    subgraph "Stage 2: Filtering Narrow"
        FilterHealth["🩺 Filter Health Events<br/>event_type IN<br/>(app_crashed, high_latency, low_fps)<br/>(Narrow - no shuffle)"]
    end

    subgraph "Stage 3: Windowed Aggregations Wide - SHUFFLE"
        Window1["⏰ Player Activity<br/>- 5-minute tumbling windows<br/>- Watermark: 10 minutes<br/>- GroupBy: window + game_id<br/>- Agg: countDistinct users/sessions"]
        Window2["⏰ Game Health<br/>- 5-minute tumbling windows<br/>- Watermark: 10 minutes<br/>- GroupBy: window + game_id + event_type<br/>- Agg: count incidents + affected users"]
    end

    subgraph "State Management"
        State["💾 State Store RocksDB-like<br/>- Window data per partition<br/>- Handles late arrivals<br/>- Evicts old windows<br/>- Checkpointed to disk"]
    end

    subgraph "Output Sinks"
        Console1["🖥️ Console Sink<br/>player_activity_console<br/>Update mode<br/>Trigger: 10 sec"]
        Console2["🖥️ Console Sink<br/>game_health_console<br/>Update mode<br/>Trigger: 10 sec"]
        Parquet1["💾 Parquet Sink<br/>player_activity_parquet<br/>Append mode<br/>Partitioned by: game_id<br/>Trigger: 30 sec"]
        Parquet2["💾 Parquet Sink<br/>game_health_parquet<br/>Append mode<br/>Partitioned by: game_id<br/>Trigger: 30 sec"]
    end

    subgraph "Fault Tolerance"
        Checkpoint1["📍 Checkpoint<br/>/opt/spark-data/checkpoints/player_activity<br/>- Kafka offsets<br/>- State data<br/>- Metadata"]
        Checkpoint2["📍 Checkpoint<br/>/opt/spark-data/checkpoints/game_health<br/>- Kafka offsets<br/>- State data<br/>- Metadata"]
    end

    %% Data Flow
    Kafka --> Read
    Driver -.controls.-> Executor
    Executor -.executes.-> Read
    Executor -.executes.-> Parse
    Executor -.executes.-> FilterHealth
    Executor -.executes.-> Window1
    Executor -.executes.-> Window2
    
    Read --> Parse
    Parse --> Window1
    Parse --> FilterHealth
    FilterHealth --> Window2
    
    Window1 <--> State
    Window2 <--> State
    
    Window1 --> Console1
    Window1 --> Parquet1
    Window2 --> Console2
    Window2 --> Parquet2
    
    Parquet1 --> Checkpoint1
    Parquet2 --> Checkpoint2
    
    %% Styling
    classDef sourceStyle fill:#ff6b6b,stroke:#c92a2a,color:#fff
    classDef transformStyle fill:#4ecdc4,stroke:#0e9594,color:#fff
    classDef aggregateStyle fill:#ffe66d,stroke:#f0a500,color:#000
    classDef sinkStyle fill:#95e1d3,stroke:#38ada9,color:#000
    classDef stateStyle fill:#a8dadc,stroke:#457b9d,color:#000
    classDef controlStyle fill:#f1faee,stroke:#1d3557,color:#000
    
    class Kafka sourceStyle
    class Read,Parse,FilterHealth transformStyle
    class Window1,Window2 aggregateStyle
    class Console1,Console2,Parquet1,Parquet2 sinkStyle
    class State,Checkpoint1,Checkpoint2 stateStyle
    class Driver,Executor controlStyle
```

---

## Detailed Component Breakdown

### **1. Source: Kafka**
```python
.readStream.format("kafka")
.option("subscribe", "game-events")
.option("startingOffsets", "latest")
.option("maxOffsetsPerTrigger", "10000")
```

- **8 Kafka partitions** → 8 initial Spark partitions
- **Latest offsets**: Only new messages (not historical)
- **Rate limiting**: Max 10,000 events per batch per partition
- **Exactly-once**: Offset tracking via checkpoints

### **2. Transformation: Parse JSON**
```python
from_json(col("value").cast("string"), schema)
.withColumn("event_timestamp", to_timestamp(col("timestamp")))
```

- **Narrow transformation**: No data movement
- **Explicit schema**: Type safety + performance
- **Event time extraction**: Critical for windowing

### **3. Branching: Two Analytics Streams**

**Path A - Player Activity (All Events)**
- No filtering
- Goes directly to windowing

**Path B - Game Health (Filtered Events)**
- Filters for: crashes, latency, FPS issues
- Predicate pushdown optimization
- Reduces data volume before shuffle

### **4. Windowed Aggregations (SHUFFLE!)**

**Player Activity Windows:**
```python
.withWatermark("event_timestamp", "10 minutes")
.groupBy(window("event_timestamp", "5 minutes"), "game_id")
.agg(countDistinct("user_id"), count("*"), ...)
```

- **5-minute tumbling windows**: Non-overlapping
- **10-minute watermark**: Accept late data up to 10 min
- **GroupBy causes SHUFFLE**: Data redistributed by (window, game_id)
- **State required**: Maintains window state across batches

**Game Health Windows:**
- Same windowing strategy
- Additional groupBy: `event_type`
- Tracks crash/latency incidents per game

### **5. State Management**

```
State Store (Distributed Key-Value):
├─ Key: (window_start, window_end, game_id)
├─ Value: (active_players=45, total_events=1200, ...)
└─ Eviction: Windows older than watermark
```

- **Persistent**: Stored in checkpoint directory
- **Partitioned**: State sharded across partitions
- **Incremental updates**: Merge new batch with existing state

### **6. Multiple Sinks (4 Queries)**

Each sink is an **independent streaming query** with:
- Own checkpoint location
- Own trigger interval
- Own output mode

**Console Sinks (Debugging):**
- Update mode: Only changed rows
- 10-second trigger
- No exactly-once guarantee

**Parquet Sinks (Production-like):**
- Append mode: Only finalized windows
- 30-second trigger
- Partitioned by `game_id` for query efficiency
- Exactly-once via idempotent writes

---

## Spark Architecture Concepts Demonstrated

```mermaid
graph LR
    subgraph "Micro-Batch Execution Loop"
        A["1. Query Kafka<br/>for new offsets"] --> B["2. Create DataFrame<br/>for batch"]
        B --> C["3. Execute DAG<br/>transformations"]
        C --> D["4. Update state<br/>store"]
        D --> E["5. Write to<br/>sinks"]
        E --> F["6. Commit<br/>checkpoint"]
        F --> A
    end
    
    style A fill:#ffd93d
    style B fill:#6bcf7f
    style C fill:#4d96ff
    style D fill:#a8dadc
    style E fill:#95e1d3
    style F fill:#f77f00
```

### **DAG Stages**

```
Stage 1: Read + Parse (Narrow)
├─ No shuffle
├─ Pipeline optimizations
└─ Data locality preferred

    ↓ SHUFFLE BOUNDARY ↓

Stage 2: Exchange (Hash Partition by window+game_id)
├─ Network I/O
├─ Creates shuffle files
└─ Redistributes data

    ↓

Stage 3: Aggregation
├─ Merge with state
├─ Compute metrics
└─ Finalize windows
```

### **Trigger Intervals**

```
Console: Every 10 seconds
├─ Batch 0: 00:00-00:10
├─ Batch 1: 00:10-00:20
└─ Batch 2: 00:20-00:30

Parquet: Every 30 seconds
├─ Batch 0: 00:00-00:30
├─ Batch 1: 00:30-01:00
└─ Batch 2: 01:00-01:30
```

---

## File Purpose Summary

| Aspect | Details |
|--------|---------|
| **Primary Goal** | Real-time game analytics with Spark Structured Streaming |
| **Input** | Kafka topic with game events (8 partitions) |
| **Processing** | Windowed aggregations with watermarking |
| **Outputs** | Console (debugging) + Parquet files (data lake) |
| **Key Features** | Exactly-once semantics, fault tolerance, state management |
| **Learning Focus** | Spark architecture, micro-batches, partitioning, shuffles |

This pipeline is designed as both a **functional analytics system** and an **educational tool** to understand Spark Streaming internals at Netflix scale!
