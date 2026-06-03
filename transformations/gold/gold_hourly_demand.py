from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.materialized_view(
    name="gold_hourly_demand",
    comment="Gold layer: Hourly pickup demand patterns for capacity planning",
    cluster_by=["pickup_hour"]
)
def gold_hourly_demand():
    """
    Gold layer: Hourly demand analysis
    Analyzes pickup patterns by hour for demand forecasting
    """
    return (
        spark.read.table("silver_trips_cleaned")
        .groupBy("pickup_hour")
        .agg(
            F.count("*").alias("total_pickups"),
            F.avg("trip_distance").alias("avg_distance"),
            F.avg("trip_duration_minutes").alias("avg_duration_minutes"),
            F.avg("total_amount").alias("avg_fare"),
            F.sum("total_amount").alias("total_revenue")
        )
        .orderBy("pickup_hour")
    )
