from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.materialized_view(
    name="gold_daily_trip_stats",
    comment="Gold layer: Daily aggregated taxi trip statistics",
    cluster_by=["pickup_date"]
)
def gold_daily_trip_stats():
    """
    Gold layer: Daily trip statistics
    Aggregates metrics by date for reporting and analysis
    """
    return (
        spark.read.table("silver_trips_cleaned")
        .groupBy("pickup_date")
        .agg(
            F.count("*").alias("total_trips"),
            F.sum("total_amount").alias("total_revenue"),
            F.avg("total_amount").alias("avg_fare"),
            F.avg("trip_distance").alias("avg_distance"),
            F.avg("trip_duration_minutes").alias("avg_duration_minutes"),
            F.avg("tip_amount").alias("avg_tip"),
            F.sum("passenger_count").alias("total_passengers"),
            F.avg("passenger_count").alias("avg_passengers_per_trip"),
            F.max("total_amount").alias("max_fare"),
            F.min("total_amount").alias("min_fare")
        )
        .orderBy("pickup_date")
    )
