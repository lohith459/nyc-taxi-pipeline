from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.materialized_view(
    name="gold_popular_locations",
    comment="Gold layer: Popular pickup and dropoff locations analysis"
)
def gold_popular_locations():
    """
    Gold layer: Location popularity analysis
    Identifies top pickup and dropoff locations with trip metrics
    """
    # Pickup locations
    pickups = (
        spark.read.table("silver_trips_cleaned")
        .groupBy(F.col("PULocationID").alias("location_id"))
        .agg(
            F.count("*").alias("pickup_count"),
            F.avg("trip_distance").alias("avg_trip_distance_from_here"),
            F.avg("total_amount").alias("avg_fare_from_here")
        )
    )
    
    # Dropoff locations
    dropoffs = (
        spark.read.table("silver_trips_cleaned")
        .groupBy(F.col("DOLocationID").alias("location_id"))
        .agg(
            F.count("*").alias("dropoff_count"),
            F.avg("trip_distance").alias("avg_trip_distance_to_here"),
            F.avg("total_amount").alias("avg_fare_to_here")
        )
    )
    
    # Combine pickup and dropoff stats
    return (
        pickups.join(dropoffs, "location_id", "full_outer")
        .select(
            "location_id",
            F.coalesce("pickup_count", F.lit(0)).alias("pickup_count"),
            F.coalesce("dropoff_count", F.lit(0)).alias("dropoff_count"),
            (F.coalesce("pickup_count", F.lit(0)) + 
             F.coalesce("dropoff_count", F.lit(0))).alias("total_activity"),
            "avg_trip_distance_from_here",
            "avg_trip_distance_to_here",
            "avg_fare_from_here",
            "avg_fare_to_here"
        )
        .orderBy(F.desc("total_activity"))
    )
