"""
Spark Streaming Pipeline
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, window, count, countDistinct, approx_count_distinct, avg, max, min, sum as spark_sum,
    from_json, to_timestamp, current_timestamp, expr, lit
)
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, 
    DoubleType, MapType, TimestampType
)
import sys


# ============================================================================
# SPARK ARCHITECTURE CONCEPT #1: DRIVER vs EXECUTORS
# ============================================================================
# The Driver is running THIS code right now. It:
#   - Converts your transformations into a DAG (Directed Acyclic Graph)
#   - Divides DAG into stages and tasks
#   - Schedules tasks on executors
#   - Collects results
#
# Executors are worker processes that:
#   - Execute tasks assigned by the driver
#   - Store data in memory/disk
#   - Report back to the driver
#
# In our docker-compose, we have:
#   - 1 Driver (embedded in this Python process)
#   - 1 Worker with 2 cores = 2 parallel tasks max
# ============================================================================


def create_spark_session():
    """
    Create Spark Session with optimized configurations
    
    SparkSession is the entry point. It creates:
    - SparkContext (connection to cluster)
    - SQLContext (for DataFrame operations)
    - StreamingContext (for streaming)
    """
    
    spark = SparkSession.builder \
        .appName("Netflix-Games-Analytics-Streaming") \
        .master("spark://spark-master:7077") \
        .config("spark.executor.memory", "2g") \
        .config("spark.executor.cores", "2") \
        .config("spark.sql.shuffle.partitions", "8") \
        .config("spark.streaming.kafka.consumer.cache.enabled", "false") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .getOrCreate()
    
    # Set log level to reduce noise (but keep for debugging)
    spark.sparkContext.setLogLevel("WARN")
    
    print("=" * 80)
    print("SPARK SESSION INITIALIZED")
    print("=" * 80)
    print(f"Master: {spark.sparkContext.master}")
    print(f"App Name: {spark.sparkContext.appName}")
    print(f"Executor Memory: {spark.conf.get('spark.executor.memory')}")
    print(f"Shuffle Partitions: {spark.conf.get('spark.sql.shuffle.partitions')}")
    print(f"Adaptive Query Execution: {spark.conf.get('spark.sql.adaptive.enabled')}")
    print("=" * 80)
    
    return spark

# Why explicit schema?
# 1. Performance: Avoids schema inference (requires scanning data)
# 2. Type Safety: Prevents runtime errors
# 3. Evolution: Can handle schema changes gracefully

def get_event_schema():
    """Define schema for game events - matches our simulator output"""
    
    return StructType([
        StructField("event_id", StringType(), nullable=False),
        StructField("timestamp", StringType(), nullable=False),
        StructField("user_id", StringType(), nullable=False),
        StructField("session_id", StringType(), nullable=False),
        StructField("game_id", StringType(), nullable=False),
        StructField("event_type", StringType(), nullable=False),
        StructField("event_data", MapType(StringType(), StringType()), nullable=True),
        StructField("device_type", StringType(), nullable=True),
        StructField("platform", StringType(), nullable=True),
        StructField("geo_location", StringType(), nullable=True),
        StructField("app_version", StringType(), nullable=True)
    ])


# Kafka partitions map to Spark partitions!
# If Kafka has 8 partitions, you can have max 8 parallel readers

def read_kafka_stream(spark):
    """
    Read streaming data from Kafka
    
    ARCHITECTURE DEEP DIVE:
    - Creates a streaming DataFrame (lazy evaluation)
    - Each micro-batch queries Kafka for new data
    - Tracks offsets automatically (exactly-once semantics)
    - Can replay from checkpoint if job fails
    """
    kafka_df = spark \
        .readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "kafka:9092") \
        .option("subscribe", "game-events") \
        .option("startingOffsets", "latest") \
        .option("failOnDataLoss", "false") \
        .option("maxOffsetsPerTrigger", "10000") \
        .load()
    
    print("Kafka stream connected")
    print(f"Schema: {kafka_df.schema}")
    print(f"Columns: {kafka_df.columns}")
    
    return kafka_df


# Transformations create a DAG but don't execute immediately!
# - Narrow transformations: No shuffle (map, filter, select)
# - Wide transformations: Require shuffle (groupBy, join, repartition)
#

def parse_events(kafka_df):
    """
    Parse JSON events from Kafka
    
    TRANSFORMATION TYPE: Narrow (map-like operation)
    - No shuffle required
    - Can pipeline with other narrow transformations
    - Executed in same stage
    """
    
    schema = get_event_schema()
    
    # Parse JSON from Kafka value field
    parsed_df = kafka_df \
        .selectExpr("CAST(value AS STRING) as json_str") \
        .select(from_json(col("json_str"), schema).alias("data")) \
        .select("data.*") \
        .withColumn("event_timestamp", to_timestamp(col("timestamp"))) \
        .withColumn("processing_time", current_timestamp())
    
    print("JSON parsing configured")
    print(f"Output Schema:")
    parsed_df.printSchema()
    
    return parsed_df


# Structured Streaming uses micro-batches:
#   1. Query Kafka for new data (based on offsets)
#   2. Process micro-batch through DAG
#   3. Write results to sink
#   4. Update checkpoint with new offsets
#   5. Repeat (default: as fast as possible)
#
# WATERMARKING solves the "how long to wait for late data" problem:
#   - Processing time = when Spark processes it
#   - Watermark = threshold for discarding late data

def create_player_activity_stream(events_df):
    """
    Real-time player activity metrics with windowing
    
    ARCHITECTURE CONCEPTS DEMONSTRATED:
    1. Windowing: Tumbling 5-minute windows
    2. Watermarking: Accept data up to 10 minutes late
    3. Aggregation: GroupBy causes SHUFFLE (wide transformation)
    4. State Management: Spark maintains state for each window
    
    Stage 1: Read & parse (narrow transformations)
    Stage 2: Shuffle for groupBy
    Stage 3: Aggregation
    """
    
    activity_stream = events_df \
        .withWatermark("event_timestamp", "10 minutes") \
        .groupBy(
            window(col("event_timestamp"), "5 minutes"),
            col("game_id")
        ) \
        .agg(
            approx_count_distinct("user_id").alias("active_players"),
            count("*").alias("total_events"),
            approx_count_distinct("session_id").alias("active_sessions"),
            count(expr("CASE WHEN event_type = 'session_start' THEN 1 END")).alias("new_sessions"),
            count(expr("CASE WHEN event_type = 'session_end' THEN 1 END")).alias("ended_sessions")
        ) \
        .select(
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            col("game_id"),
            col("active_players"),
            col("total_events"),
            col("active_sessions"),
            col("new_sessions"),
            col("ended_sessions")
        )
    
    print("Player activity stream configured")
    print(f"   Window Duration: 5 minutes")
    print(f"   Watermark Delay: 10 minutes")
    print(f"   Aggregations: Active players, sessions, events")
    
    return activity_stream


def create_game_health_stream(events_df):
    """
    Monitor game health metrics (crashes, latency, FPS)
    
    PARTITIONING STRATEGY NOTE:
    - Filter is a narrow transformation (no shuffle)
    - Can be pushed down to source (predicate pushdown)
    - Reduces data volume early in the pipeline
    """
    
    # Filter for performance events only
    health_events = events_df.filter(
        col("event_type").isin([
            "app_crashed",
            "high_latency_detected",
            "low_fps_detected"
        ])
    )
    
    # Aggregate by 5-minute windows
    health_stream = health_events \
        .withWatermark("event_timestamp", "10 minutes") \
        .groupBy(
            window(col("event_timestamp"), "5 minutes"),
            col("game_id"),
            col("event_type")
        ) \
        .agg(
            count("*").alias("incident_count"),
            approx_count_distinct("user_id").alias("affected_users")
        ) \
        .select(
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            col("game_id"),
            col("event_type"),
            col("incident_count"),
            col("affected_users")
        )
    
    print("Game health monitoring configured")
    print(f"   Monitoring: crashes, latency, FPS issues")
    
    return health_stream



# Checkpointing is CRITICAL for exactly-once semantics!
# What's stored in checkpoint:
#   1. Kafka offsets (where we're reading from)
#   2. State data (for windowed aggregations)
#   3. Metadata (query configuration)

# If job crashes:
#   - Reads checkpoint to find last processed offset
#   - Restores window state
#   - Continues from where it left off



def write_to_console(stream_df, query_name, output_mode="update"):
    
    query = stream_df \
        .writeStream \
        .outputMode(output_mode) \
        .format("console") \
        .option("truncate", "false") \
        .option("numRows", "10") \
        .queryName(query_name) \
        .trigger(processingTime="10 seconds") \
        .start()
    
    return query


def write_to_parquet(stream_df, query_name, checkpoint_location, output_path):
    """
    Write stream to Parquet files (Data Lake / Iceberg proxy)
    
    ARCHITECTURE CONCEPT: PARTITIONING FOR DATA LAKE
    - Partition by date for efficient queries
    - Parquet is columnar format (efficient for analytics)
    - In production, Netflix uses Apache Iceberg (adds transactions, time travel)
    
    CHECKPOINTING:
    - Stores Kafka offsets and state
    - Enables exactly-once semantics
    - Required for production streaming jobs
    """
    
    query = stream_df \
        .writeStream \
        .outputMode("append") \
        .format("parquet") \
        .option("path", output_path) \
        .option("checkpointLocation", checkpoint_location) \
        .partitionBy("game_id") \
        .queryName(query_name) \
        .trigger(processingTime="30 seconds") \
        .start()
    
    print(f"Writing to Parquet: {output_path}")
    print(f"   Checkpoint: {checkpoint_location}")
    print(f"   Partitioned by: game_id")
    
    return query


def main():    
    # Create Spark session
    spark = create_spark_session()
    
    # Read from Kafka
    kafka_df = read_kafka_stream(spark)
    
    # Parse events
    events_df = parse_events(kafka_df)
    
    # Create streaming aggregations
    player_activity = create_player_activity_stream(events_df)
    game_health = create_game_health_stream(events_df)
    
    # You can write the same stream to multiple sinks!
    # Each sink runs as a separate query with its own:
    #   - Checkpoint
    #   - State management
    #   - Offset tracking

    # Write parsed events to data lake FIRST
    # Both streaming and batch analytics read from here
    queries.append(write_to_parquet(
        events_df,  
        "raw_events_datalake",
        "/opt/spark-data/checkpoints/raw_events",
        "/opt/spark-output/raw_events"
    ))

    
    # Start queries
    queries = []
    
    # Console outputs for monitoring
    queries.append(write_to_console(player_activity, "player_activity_console", "update"))
    queries.append(write_to_console(game_health, "game_health_console", "update"))
    
    # Parquet outputs for data lake - AGGREGATED METRICS
    queries.append(write_to_parquet(
        player_activity,
        "player_activity_parquet",
        "/opt/spark-data/checkpoints/player_activity",
        "/opt/spark-output/streaming_metrics/player_activity"
    ))
    queries.append(write_to_parquet(
        game_health,
        "game_health_parquet",
        "/opt/spark-data/checkpoints/game_health",
        "/opt/spark-output/streaming_metrics/game_health"
    ))
    
    print("\nALL STREAMING QUERIES STARTED")
    print("Active Queries:")
    for q in queries:
        print(f"  - {q.name}: {q.id}")
    print("\nSpark UI: http://localhost:8080")
    print("Check the UI to see:")
    print("   - DAG visualization")
    print("   - Stage breakdown")
    print("   - Task execution")
    print("   - Shuffle read/write metrics")
    print("\nPress Ctrl+C to stop\n")
    
    # Wait for termination
    try:
        for q in queries:
            q.awaitTermination()
    except KeyboardInterrupt:
        print("\n\nStopping all queries...")
        for q in queries:
            q.stop()
        print("All queries stopped")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
