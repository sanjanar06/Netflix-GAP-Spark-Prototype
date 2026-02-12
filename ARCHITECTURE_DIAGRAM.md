# Netflix Games Analytics Platform - Architecture Diagram

## Visual Architecture

```
┌─────────────────────────────────────────────────────────────────────────┐
│                    NETFLIX GAMES ANALYTICS PLATFORM                      │
└─────────────────────────────────────────────────────────────────────────┘


                        🎮 Game Event Simulator
                        ┌─────────────────────┐
                        │  Event Generator    │
                        │  (Python Script)    │
                        │                     │
                        │  • Session Events   │
                        │  • Gameplay Events  │
                        │  • Performance Data │
                        └──────────┬──────────┘
                                   │
                                   │ JSON Events
                                   │ 50-100/sec
                                   ▼
                        ┌─────────────────────┐
                        │   Apache Kafka      │
                        │   (KRaft Mode)      │
                        │                     │
                        │  📊 8 Partitions    │
                        │  Retention: 7 days  │
                        └──────────┬──────────┘
                                   │
                 ┌─────────────────┴─────────────────┐
                 │                                   │
                 │                                   │
                 ▼                                   ▼
    ┌────────────────────────┐          ┌────────────────────────┐
    │  Spark Streaming       │          │  Spark Batch           │
    │  ⚡ Real-Time Layer    │          │  📈 Historical Layer   │
    │                        │          │                        │
    │  • Micro-batches (10s) │          │  • DAU/MAU Metrics     │
    │  • Windowed Aggs       │          │  • Retention Cohorts   │
    │  • State Management    │          │  • Player Segments     │
    │  • Watermarking        │          │  • Trend Analysis      │
    │  • Checkpointing       │          │  • Level Analytics     │
    └────────────┬───────────┘          └───────────┬────────────┘
                 │                                   │
                 │  Write                   Read/Write │
                 │                                   │
                 ▼                                   ▼
    ┌──────────────────────────────────────────────────────────┐
    │              💾 Parquet Files (Data Lake)                │
    │                                                           │
    │  output/                                                  │
    │  ├── player_activity/    (Partitioned by game_id)       │
    │  ├── game_health/        (Performance metrics)          │
    │  └── analytics/                                          │
    │      ├── dau_mau/                                        │
    │      ├── retention_cohorts/                              │
    │      ├── player_segments/                                │
    │      ├── level_progression/                              │
    │      └── weekly_trends/                                  │
    └────────────────────────┬─────────────────────────────────┘
                             │
                             │ Read
                             │
                             ▼
              ┌─────────────────────────────┐
              │  🖥️  Streamlit Dashboard   │
              │   (http://localhost:8501)   │
              │                             │
              │  📊 Real-Time Monitoring    │
              │  📈 Historical Trends       │
              │  👥 Player Segmentation     │
              │  🎯 Game Performance        │
              │  ⚙️  Spark Architecture     │
              └─────────────────────────────┘
                             │
                             ▼
                    ✨ Actionable Insights


═══════════════════════════════════════════════════════════════

COMPONENT DETAILS:

┌─────────────────────┐
│ 🎮 Event Simulator  │
├─────────────────────┤
│ Language: Python    │
│ Events: 50-100/sec  │
│ Schema: Netflix     │
│ State: Stateful     │
└─────────────────────┘

┌─────────────────────┐
│ 📊 Kafka (KRaft)    │
├─────────────────────┤
│ Topics: 6           │
│ Partitions: 8 each  │
│ Replication: 1      │
│ No ZooKeeper!       │
└─────────────────────┘

┌─────────────────────┐
│ ⚡ Spark Streaming  │
├─────────────────────┤
│ Mode: Structured    │
│ Trigger: 10 seconds │
│ Watermark: 10 min   │
│ Checkpointing: Yes  │
└─────────────────────┘

┌─────────────────────┐
│ 📈 Spark Batch      │
├─────────────────────┤
│ Window Functions    │
│ Self-Joins          │
│ Complex Aggs        │
│ Adaptive Execution  │
└─────────────────────┘

┌─────────────────────┐
│ 💾 Data Lake        │
├─────────────────────┤
│ Format: Parquet     │
│ Compression: Snappy │
│ Partitioned: Yes    │
│ Iceberg-like        │
└─────────────────────┘

┌─────────────────────┐
│ 🖥️  Dashboard       │
├─────────────────────┤
│ Framework: Streamlit│
│ Charts: Plotly      │
│ Pages: 5            │
│ Auto-refresh: 30s   │
└─────────────────────┘

═══════════════════════════════════════════════════════════════

DATA FLOW:

1. Simulator generates events → 2. Kafka buffers events → 
3. Streaming writes raw events to data lake → 
4. Streaming also writes aggregated metrics →
5. Batch reads raw events for historical analysis → 
6. Dashboard reads both streaming metrics and batch analytics → 7. Users get insights

NETFLIX ARCHITECTURE PATTERN:
- Raw events = single source of truth (/output/raw_events/)
- Streaming metrics = real-time views (/output/streaming_metrics/)
- Batch analytics = historical analysis (/output/analytics/)

═══════════════════════════════════════════════════════════════

MONITORING ENDPOINTS:

🌐 Spark Master UI:  http://localhost:8080
🌐 Dashboard:        http://localhost:8501
🌐 Kafka:            localhost:9092
🌐 Jupyter:          http://localhost:8888

═══════════════════════════════════════════════════════════════
```

## Mermaid Diagram (Can be rendered in GitHub/Markdown viewers)

```mermaid
graph TB
    subgraph "Event Generation"
        A[🎮 Game Event Simulator<br/>Python Script<br/>50-100 events/sec]
    end
    
    subgraph "Message Queue"
        B[📊 Apache Kafka KRaft<br/>8 Partitions<br/>Durable Event Streaming]
    end
    
    subgraph "Real-Time Processing"
        C[⚡ Spark Streaming<br/>Micro-batches 10s<br/>Windowed Aggregations<br/>State Management]
    end
    
    subgraph "Batch Processing"
        D[📈 Spark Batch Analytics<br/>DAU/MAU Metrics<br/>Retention Cohorts<br/>Player Segmentation]
    end
    
    subgraph "Data Lake"
        E1[💾 Raw Events<br/>Source of Truth<br/>Parquet/Date Partitioned]
        E2[💾 Streaming Metrics<br/>Real-time Views<br/>Partitioned by game_id]
        E3[💾 Batch Analytics<br/>Historical Analysis<br/>Multiple Datasets]
    end
    
    subgraph "Visualization"
        F[🖥️ Streamlit Dashboard<br/>5 Interactive Pages<br/>Real-time + Historical<br/>Auto-refresh]
    end
    
    subgraph "Insights"
        G[✨ Actionable Business Insights<br/>Player Behavior<br/>Game Performance<br/>Engagement Metrics]
    end
    
    A -->|JSON Events| B
    B -->|Consume Stream| C
    C -->|Write Raw Events| E1
    C -->|Write Aggregations| E2
    E1 -->|Read Raw Events| D
    D -->|Write Results| E3
    E2 --> F
    E3 --> F
    F --> G
    
    style A fill:#E3F2FD,stroke:#1976D2,stroke-width:2px
    style B fill:#FFF3E0,stroke:#F57C00,stroke-width:2px
    style C fill:#F3E5F5,stroke:#7B1FA2,stroke-width:2px
    style D fill:#E8F5E9,stroke:#388E3C,stroke-width:2px
    style E fill:#FFF9C4,stroke:#F9A825,stroke-width:2px
    style F fill:#FFEBEE,stroke:#C62828,stroke-width:2px
    style G fill:#F1F8E9,stroke:#689F38,stroke-width:2px
```

## Detailed Component Interaction

```
┌─────────────────────────────────────────────────────────────┐
│                    SPARK ARCHITECTURE                        │
├─────────────────────────────────────────────────────────────┤
│                                                              │
│   ┌──────────┐                                              │
│   │  Driver  │  Creates DAG, schedules tasks                │
│   └────┬─────┘                                              │
│        │                                                     │
│        ├──────────────┬──────────────┬──────────────┐       │
│        │              │              │              │       │
│   ┌────▼────┐    ┌───▼────┐    ┌───▼────┐    ┌───▼────┐   │
│   │Executor │    │Executor│    │Executor│    │Executor│   │
│   │  Core 1 │    │  Core 2│    │  Core 3│    │  Core 4│   │
│   └─────────┘    └────────┘    └────────┘    └────────┘   │
│                                                              │
│   1 Partition = 1 Task = 1 Core                             │
│   Kafka 8 partitions → Spark 8 initial partitions           │
└─────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────┐
│                    STATE MANAGEMENT                          │
├─────────────────────────────────────────────────────────────┤
│                                                              │
│   Batch T0:  [Window State]  →  [State Store]              │
│              [00:00-00:05]       [Checkpoint]               │
│                    │                                         │
│   Batch T1:  [Read State] → [Update] → [Write State]       │
│              [00:05-00:10]   [Append]   [Checkpoint]        │
│                                                              │
│   Watermark: Discard events older than 10 minutes           │
│   Exactly-Once: Checkpointed offsets guarantee              │
└─────────────────────────────────────────────────────────────┘
```

---

**Note**: This diagram can be:
1. Copied directly into your documentation
2. The Mermaid version will render automatically in GitHub/GitLab
3. Can be converted to image using tools like https://mermaid.live/

Would you like me to try generating the image again later, or would you prefer to use one of these text-based diagrams?
