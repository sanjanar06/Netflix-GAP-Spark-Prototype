# 🎮 Netflix Games Analytics Platform - Prototype

> A Spark-based real-time analytics platform inspired by Netflix's production architecture for game telemetry and player analytics.

## 📚 Table of Contents
- [Netflix's Production Architecture](#netflixs-production-architecture)
- [Our Prototype Architecture](#our-prototype-architecture)
- [Quick Start](#quick-start)
- [Project Structure](#project-structure)
- [Key Concepts](#key-concepts)
- [Interview Preparation](#interview-preparation)

---

## 🏗️ Netflix's Production Architecture

Netflix's Games Analytics Platform processes **100+ million events per second at peak**, handling trillions of events daily across their gaming, streaming, and advertising platforms.

### Core Components

```mermaid
graph TB
    A[Game Clients] -->|Events| B[API Gateway]
    B -->|Publish| C[Apache Kafka<br/>KRaft Mode]
    C -->|Stream| D[Apache Flink<br/>Data Mesh]
    D -->|Transform| E[Apache Iceberg<br/>Data Lake S3]
    D -->|Index| F[Apache Druid<br/>Real-time Analytics]
    D -->|Graph| G[Real-Time Distributed Graph<br/>Cassandra]
    F -->|Query| H[Dashboards & BI]
    G -->|Query| I[Cross-domain Analytics]
```

### Technology Stack

| Component | Technology | Purpose | Scale |
|-----------|-----------|---------|-------|
| **Event Ingestion** | Apache Kafka (KRaft) | Durable event streaming | 1M msgs/sec per topic |
| **Stream Processing** | Apache Flink (Keystone/Data Mesh) | Real-time transformations | Trillions of events/day |
| **Data Lake** | Apache Iceberg on S3 | Analytical storage | ~1 exabyte |
| **Real-time Analytics** | Apache Druid | Sub-second query latency | Billions of rows |
| **Graph Database** | Cassandra (KVDAL) | User journey tracking | Billions of nodes/edges |
| **Orchestration** | Data Mesh Platform | Pipeline management | - |

### Key Architectural Patterns

**1. Event-Driven Architecture**
- Game clients publish events to Kafka immediately on user actions
- Events are immutable and ordered within partitions
- Multiple consumers process the same events for different use cases

**2. Lambda Architecture** (Batch + Stream)
- **Stream Layer**: Real-time processing with Flink for immediate insights
- **Batch Layer**: Historical analysis with Spark for deep analytics
- **Serving Layer**: Druid for low-latency queries on both layers

**3. Data Mesh Philosophy**
- Domain-oriented decentralization (games, streaming, ads)
- Self-serve data infrastructure
- Federated governance with centralized standards

**4. Real-Time Distributed Graph (RDG)**
- Tracks cross-domain user journeys (e.g., watch show → play related game)
- Near real-time updates (sub-second latency)
- Graph queries for personalization and recommendations

---

## 🚀 Our Prototype Architecture

We've simplified Netflix's architecture for learning and demonstration:

```mermaid
graph TB
    A[Event<br/>Simulator] -->|JSON| B[Kafka<br/>KRaft]
    B -->|Consume| C[Spark<br/>Streaming]
    C -->|Write Raw| D[Raw Events<br/>Data Lake]
    C -->|Aggregate| E[Streaming<br/>Metrics]
    D -->|Read| F[Spark<br/>Batch]
    F -->|Analyze| G[Analytics<br/>Output]
    E --> H[Dashboard]
    G --> H
    
    style D fill:#FFE082,stroke:#F57C00,stroke-width:3px
```

### What We're Building

**✅ Included in Prototype:**
- KRaft-mode Kafka (modern, no ZooKeeper)
- Spark Structured Streaming for real-time processing
- Event simulation with realistic game telemetry
- Parquet-based data lake (Iceberg proxy)
- Batch analytics with Spark SQL
- Real-time dashboard

**🎯 Netflix Concepts Demonstrated:**
- Event streaming patterns
- Stream vs. batch processing tradeoffs
- Data partitioning strategies
- Late data handling with watermarks
- Stateful stream processing
- Metrics aggregation patterns

---

## 🏃 Quick Start

### Prerequisites
- Docker & Docker Compose
- Python 3.9+
- 4GB RAM available

### Step 1: Start Infrastructure

```bash
# Start Kafka (KRaft) and Spark cluster
docker-compose up -d

# Wait for services to be healthy (30 seconds)
docker-compose ps

# Create Kafka topics
./setup_kafka.sh
```

### Step 2: Install Python Dependencies

```bash
# Create virtual environment
python -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate

# Install dependencies
pip install -r requirements.txt
```

### Step 3: Generate Game Events

```bash
# Start event simulator (generates 100 events/sec)
python scripts/game_event_simulator.py --rate 100
```

### Step 4: Run Streaming Analytics

```bash
# In a new terminal, start Spark streaming job
python scripts/streaming_analytics.py
```

### Step 5: View Dashboard

```bash
# In another terminal, launch dashboard
streamlit run scripts/real_time_dashboard.py
```

Visit http://localhost:8501 to see real-time metrics!

---

## 📁 Project Structure

```
netflix-games-analytics/
├── config/                      # Configuration files
├── data/                        # Kafka data & checkpoints
├── output/                      # Processed data & analytics
│   ├── raw_events/             # Raw event data lake (source of truth)
│   ├── streaming_metrics/      # Real-time aggregations
│   │   ├── player_activity/    # Windowed player metrics
│   │   └── game_health/        # Performance metrics
│   └── analytics/              # Batch analytics results
│       ├── dau_mau/            # Daily/monthly active users
│       ├── retention_cohorts/  # Player retention
│       ├── player_segments/    # Engagement tiers
│       └── weekly_trends/      # Week-over-week growth
├── scripts/                     # Python scripts
│   ├── game_event_simulator.py # Event generation
│   ├── streaming_analytics.py  # Real-time processing
│   ├── batch_analytics.py      # Historical analysis
│   ├── real_time_dashboard.py  # Visualization
│   └── analytics_queries.py    # Sample queries
├── notebooks/                   # Jupyter notebooks
├── docker-compose.yml          # Infrastructure setup
├── setup_kafka.sh              # Kafka topic creation
└── requirements.txt            # Python dependencies
```

---

## 🧠 Key Concepts

### Event Schema

Every game event follows this structure:

```json
{
  "event_id": "uuid-v4",
  "timestamp": "2024-01-15T10:30:00Z",
  "user_id": "user_12345",
  "game_id": "game_abc",
  "event_type": "level_completed",
  "event_data": {
    "level_id": 5,
    "score": 1250,
    "duration_seconds": 180
  },
  "device_type": "mobile",
  "platform": "ios",
  "geo_location": "US-CA"
}
```

### Event Types

- **Session Events**: `session_start`, `session_end`
- **Gameplay Events**: `level_started`, `level_completed`, `level_failed`
- **Monetization**: `purchase_initiated`, `purchase_completed`
- **Engagement**: `achievement_unlocked`, `tutorial_completed`
- **Performance**: `app_crashed`, `high_latency_detected`

### Stream Processing Patterns

**1. Windowed Aggregations**
```python
# Count active players per game in 5-minute windows
df.groupBy(
    window("timestamp", "5 minutes"),
    "game_id"
).agg(
    countDistinct("user_id").alias("active_players")
)
```

**2. Stateful Processing**
```python
# Track session duration (state = session start time)
df.groupBy("user_id", "session_id")\
  .agg(
      min("timestamp").alias("session_start"),
      max("timestamp").alias("session_end")
  )
```

**3. Late Data Handling**
```python
# Accept events up to 1 hour late
df.withWatermark("timestamp", "1 hour")
```

---

## 🎯 Interview Preparation

### Key Discussion Points

**1. Why Kafka?**
- Durability: Events persist on disk
- Scalability: Horizontal scaling via partitions
- Decoupling: Producers and consumers are independent
- Replayability: Can reprocess historical data

**2. Stream vs. Batch**
- **Stream**: Low latency, approximate results, operational metrics
- **Batch**: High accuracy, complex joins, historical analysis
- **Netflix uses both**: Lambda architecture

**3. Partitioning Strategy**
- Partition by `user_id` for user-centric analytics
- Partition by `game_id` for game-centric analytics
- Tradeoff: Hotkeys (popular games/users) can create skew

**4. Scalability Considerations**
- **Kafka**: Add partitions, scale consumers
- **Spark**: Add executors, tune parallelism
- **Data Lake**: Partition by date for efficient queries

**5. KRaft vs. ZooKeeper**
- **KRaft** (Kafka Raft): Modern, simpler, faster recovery
- **ZooKeeper**: Legacy, being phased out
- Netflix migrated to KRaft for reduced operational complexity

### Common Interview Questions

1. **How would you handle 1M events/second?**
   - Kafka partitioning, Spark parallel processing, backpressure

2. **How do you ensure exactly-once semantics?**
   - Kafka transactions, idempotent producers, Spark checkpointing

3. **What if a Spark job fails mid-stream?**
   - Checkpointing, Kafka offset management, replay from last checkpoint

4. **How do you handle late-arriving data?**
   - Watermarks, allowed lateness windows, late data handling

5. **How would you optimize for cost?**
   - Data compression, intelligent partitioning, tiered storage

---

## 🛠️ Next Steps

This is an **incremental project**. We're building it step by step:

- [x] **Phase 1**: Infrastructure setup (Kafka + Spark)
- [ ] **Phase 2**: Event simulation and ingestion
- [ ] **Phase 3**: Real-time stream processing
- [ ] **Phase 4**: Batch analytics
- [ ] **Phase 5**: Visualization and dashboard

---

## 📖 References

- [Netflix Tech Blog: Data Mesh](https://netflixtechblog.com)
- [Netflix Tech Blog: Real-Time Distributed Graph](https://netflixtechblog.com)
- [Apache Kafka KRaft](https://kafka.apache.org/documentation/#kraft)
- [Spark Structured Streaming Guide](https://spark.apache.org/docs/latest/structured-streaming-programming-guide.html)

---

## 📝 License

This is an educational project for interview preparation. Not affiliated with Netflix.

---

**Built with ❤️ for learning and interview success!** 🚀
