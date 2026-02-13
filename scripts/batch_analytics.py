"""
Batch processing patterns to analyze:
- Daily/Weekly/Monthly aggregations
- Player behavior segmentation
- Trend analysis and forecasting
- Game balancing insights

KEY SPARK CONCEPTS:
1. Batch vs Stream Processing
2. Window Functions & Lead/Lag
3. GroupBy Optimizations
4. Join Strategies
5. Caching & Persistence
6. SQL Performance Tuning
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    date_trunc,weekofyear,year,
    col, count, countDistinct, sum as spark_sum, avg, max, min,
    datediff, current_date, date_sub, window, lag, lead,
    row_number, rank, dense_rank, percent_rank,
    when, lit, concat, round as spark_round
)
from pyspark.sql.window import Window
from pyspark.sql.types import *
from datetime import datetime, timedelta
import argparse


def create_spark_session():

    spark = SparkSession.builder \
        .appName("Netflix-Games-Analytics-Batch") \
        .master("spark://spark-master:7077") \
        .config("spark.executor.memory", "2g") \
        .config("spark.executor.cores", "2") \
        .config("spark.sql.shuffle.partitions", "8") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .config("spark.sql.adaptive.skewJoin.enabled", "true") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    
    print(f"App Name: {spark.sparkContext.appName}")
    print(f"Adaptive Query Execution: {spark.conf.get('spark.sql.adaptive.enabled')}")
    print(f"Skew Join Handling: {spark.conf.get('spark.sql.adaptive.skewJoin.enabled')}")
    
    return spark

def calculate_dau_mau(spark, data_path, output_path):
    df = spark.read.parquet(data_path)
    
    daily_metrics = df \
        .withColumn("date", col("event_timestamp").cast("date")) \
        .groupBy("date", "game_id") \
        .agg(
            countDistinct("user_id").alias("dau"),  # TRUE distinct users
            count("*").alias("daily_events"),
            countDistinct("session_id").alias("daily_sessions")
        )
    
    window_30d = Window.partitionBy("game_id").orderBy("date").rowsBetween(-29, 0)
    
    metrics_with_mau = daily_metrics \
        .withColumn("mau_30d_approx", spark_sum("dau").over(window_30d)) \
        .withColumn("dau_mau_ratio", 
                   spark_round(col("dau") / col("mau_30d_approx") * 100, 2)) \
        .orderBy("date", "game_id")
    
    metrics_with_mau.write.mode("overwrite").parquet(output_path)
    
    return metrics_with_mau


def calculate_retention_cohorts(spark, data_path, output_path):
    df = spark.read.parquet(data_path)
    
    user_cohort = df \
        .withColumn("activity_date", col("event_timestamp").cast("date")) \
        .withColumn("first_play_date", 
                   min("activity_date").over(Window.partitionBy("game_id", "user_id"))) \
        .select(
            col("game_id"),
            col("user_id"),
            col("activity_date"),
            col("first_play_date").alias("cohort_date")
        ) \
        .distinct()
    
    user_cohort = user_cohort.withColumn(
        "days_since_first_play",
        datediff(col("activity_date"), col("cohort_date"))
    )
    
    retention = user_cohort \
        .groupBy("game_id", "cohort_date", "days_since_first_play") \
        .agg(countDistinct("user_id").alias("retained_users")) \
        .orderBy("game_id", "cohort_date", "days_since_first_play")
    
    day0_users = retention \
        .filter(col("days_since_first_play") == 0) \
        .select(
            col("game_id"),
            col("cohort_date"),
            col("retained_users").alias("cohort_size")
        )
    
    retention_pct = retention \
        .join(day0_users, ["game_id", "cohort_date"]) \
        .withColumn("retention_pct", 
                   spark_round(col("retained_users") / col("cohort_size") * 100, 2)) \
        .orderBy("cohort_date", "days_since_first_play")
    
    retention_pct.write.mode("overwrite").parquet(output_path)
    
    return retention_pct


def segment_players_by_engagement(spark, data_path, output_path):
    df = spark.read.parquet(data_path)
    
    player_metrics = df \
        .groupBy("game_id", "user_id") \
        .agg(
            max("event_timestamp").alias("last_activity"),
            count("*").alias("event_count"),
            countDistinct("session_id").alias("session_count")
        ) \
        .withColumn("days_since_last_activity", 
                   datediff(current_date(), col("last_activity")))
    
    player_segments = player_metrics \
        .withColumn("engagement_tier",
            when(col("days_since_last_activity") <= 1, "Power User")
            .when(col("days_since_last_activity") <= 7, "Active")
            .when(col("days_since_last_activity") <= 30, "Casual")
            .otherwise("At Risk")
        ) \
        .withColumn("frequency_tier",
            when(col("session_count") >= 50, "High")
            .when(col("session_count") >= 10, "Medium")
            .otherwise("Low")
        )
    
    segment_summary = player_segments \
        .groupBy("game_id", "engagement_tier", "frequency_tier") \
        .agg(
            count("*").alias("player_count"),
            avg("total_events").alias("avg_events_per_player"),
            avg("session_count").alias("avg_sessions")
        ) \
        .orderBy("game_id", "engagement_tier", "frequency_tier")
    
    player_segments.write.mode("overwrite").parquet(output_path)
    
    summary_path = output_path.replace("player_segments", "segment_summary")
    segment_summary.write.mode("overwrite").parquet(summary_path)
    
    return player_segments


def analyze_level_progression(spark, events_path, output_path):
    """
    Analyze level completion rates and difficulty
    
    NETFLIX USE CASE: Game designers use this to balance difficulty
    
    SPARK CONCEPTS:
    - Multiple event types in one dataset
    - Funnel analysis with lead/lag
    """
    # For this demo, we'll generate sample level data from event_data

    sample_data = [
        ("game_1", 1, 1000, 950, 50, 95.0, 180),
        ("game_1", 2, 950, 800, 150, 84.2, 240),
        ("game_1", 3, 800, 600, 200, 75.0, 300),
        ("game_1", 4, 600, 400, 200, 66.7, 420),
        ("game_1", 5, 400, 250, 150, 62.5, 600),
    ]
    
    schema = StructType([
        StructField("game_id", StringType()),
        StructField("level_id", IntegerType()),
        StructField("attempts", IntegerType()),
        StructField("completions", IntegerType()),
        StructField("failures", IntegerType()),
        StructField("completion_rate", DoubleType()),
        StructField("avg_duration_seconds", IntegerType())
    ])
    
    level_stats = spark.createDataFrame(sample_data, schema)
    
    window_spec = Window.partitionBy("game_id").orderBy("level_id")
    
    level_analysis = level_stats \
        .withColumn("prev_completion_rate", lag("completion_rate").over(window_spec)) \
        .withColumn("difficulty_jump", 
                   spark_round(col("prev_completion_rate") - col("completion_rate"), 2)) \
        .withColumn("difficulty_rating",
            when(col("completion_rate") >= 80, "Easy")
            .when(col("completion_rate") >= 60, "Medium")
            .when(col("completion_rate") >= 40, "Hard")
            .otherwise("Very Hard")
        )
    
    level_analysis.write.mode("overwrite").parquet(output_path)
    
    return level_analysis

def calculate_weekly_trends(spark, data_path, output_path):

    df = spark.read.parquet(data_path)

    weekly_metrics = df \
        .withColumn("week_start", date_trunc("week", col("event_timestamp"))) \
        .groupBy("game_id", "week_start") \
        .agg(
            countDistinct("user_id").alias("weekly_active_users"),
            count("*").alias("weekly_events"),
            countDistinct("session_id").alias("weekly_sessions")
        )
    
    window_spec = Window.partitionBy("game_id").orderBy("week_start")
    
    trends = weekly_metrics \
        .withColumn("prev_week_users", lag("weekly_active_users").over(window_spec)) \
        .withColumn("wow_growth_pct", 
                   spark_round(
                       (col("weekly_active_users") - col("prev_week_users")) / 
                       col("prev_week_users") * 100, 
                       2
                   )) \
        .withColumn("prev_week_events", lag("weekly_events").over(window_spec)) \
        .withColumn("event_growth_pct",
                   spark_round(
                       (col("weekly_events") - col("prev_week_events")) / 
                       col("prev_week_events") * 100,
                       2
                   )) \
        .orderBy("game_id", "week_start")
    
    trends.write.mode("overwrite").parquet(output_path)
    
    return trends


def main():
    """Run all batch analytics jobs"""
    
    parser = argparse.ArgumentParser(description="Netflix Games Batch Analytics")
    parser.add_argument("--input-path", default="/opt/spark-output/raw_events",
                       help="Input data path (raw events from data lake)")
    parser.add_argument("--output-base", default="/opt/spark-output/analytics",
                       help="Base output path for analytics")
    parser.add_argument("--run-all", action="store_true",
                       help="Run all analytics jobs")
    parser.add_argument("--dau-mau", action="store_true",
                       help="Calculate DAU/MAU metrics")
    parser.add_argument("--retention", action="store_true",
                       help="Calculate retention cohorts")
    parser.add_argument("--segmentation", action="store_true",
                       help="Segment players")
    parser.add_argument("--progression", action="store_true",
                       help="Analyze level progression")
    parser.add_argument("--trends", action="store_true",
                       help="Calculate weekly trends")
    
    args = parser.parse_args()
    
    
    spark = create_spark_session()
    
    # Run selected analytics
    run_all = args.run_all or not any([
        args.dau_mau, args.retention, args.segmentation, 
        args.progression, args.trends
    ])
    
    if run_all or args.dau_mau:
        calculate_dau_mau(
            spark,
            args.input_path,
            f"{args.output_base}/dau_mau"
        )
    
    if run_all or args.retention:
        calculate_retention_cohorts(
            spark,
            args.input_path,
            f"{args.output_base}/retention_cohorts"
        )
    
    if run_all or args.segmentation:
        segment_players_by_engagement(
            spark,
            args.input_path,
            f"{args.output_base}/player_segments"
        )
    
    if run_all or args.progression:
        analyze_level_progression(
            spark,
            args.input_path,
            f"{args.output_base}/level_progression"
        )
    
    if run_all or args.trends:
        calculate_weekly_trends(
            spark,
            args.input_path,
            f"{args.output_base}/weekly_trends"
        )
    
    print("BATCH ANALYTICS COMPLETE")
    print(f"\nResults written to: {args.output_base}/")
    print("\nKey Spark Concepts Demonstrated:")
    print("   - Window Functions (lag, lead, rolling averages)")
    print("   - Self-Joins (cohort analysis)")
    print("   - Complex Aggregations")
    print("   - Date Arithmetic")
    print("   - Adaptive Query Execution")
    print("\nCheck Spark UI for execution details!")
    
    spark.stop()


if __name__ == "__main__":
    main()
