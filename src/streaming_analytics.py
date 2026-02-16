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

def create_spark_session():
    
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
    
    print(f"Master: {spark.sparkContext.master}")
    print(f"App Name: {spark.sparkContext.appName}")
    print(f"Executor Memory: {spark.conf.get('spark.executor.memory')}")
    print(f"Shuffle Partitions: {spark.conf.get('spark.sql.shuffle.partitions')}")
    print(f"Adaptive Query Execution: {spark.conf.get('spark.sql.adaptive.enabled')}")
    
    return spark

# Why explicit schema?
# 1. Performance: Avoids schema inference (requires scanning data)
# 2. Type Safety: Prevents runtime errors
# 3. Evolution: Can handle schema changes gracefully

def get_event_schema():
    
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
# If Kafka has 4 partitions, you can have max 4 parallel readers

def read_kafka_stream(spark):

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


def parse_events(kafka_df):
    schema = get_event_schema()
    
    parsed_df = kafka_df \
        .selectExpr("CAST(value AS STRING) as json_str") \
        .select(from_json(col("json_str"), schema).alias("data")) \
        .select("data.*") \
        .withColumn("event_timestamp", to_timestamp(col("timestamp"))) \
        .withColumn("processing_time", current_timestamp())
    
    return parsed_df

def create_player_activity_stream(events_df):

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
    
    return activity_stream


def create_game_health_stream(events_df):
    
    health_events = events_df.filter(
        col("event_type").isin([
            "app_crashed",
            "high_latency_detected",
            "low_fps_detected"
        ])
    )
    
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
