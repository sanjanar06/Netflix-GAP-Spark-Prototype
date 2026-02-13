I built a Netflix-style game analytics platform to deeply understand Spark's distributed architecture at scale."

Key Points:

Event-driven architecture: Kafka ingestion with 8 partitions
Real-time processing: Spark Structured Streaming with exactly-once semantics
Batch analytics: Historical analysis with window functions and cohort tracking
Visualization: Interactive dashboard for business insights
Architecture focus: Not just analytics, but understanding WHY Spark does things (DAG, shuffles, partitioning)
Technical Deep-Dives You Can Handle
Explain DAG execution from user code to tasks
Debug slow Spark jobs using UI metrics
Design partitioning strategy for skewed data
Implement exactly-once processing in streaming
Optimize shuffle-heavy operations
Scale system to 10x traffic