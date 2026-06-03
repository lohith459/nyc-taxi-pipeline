from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.table(
    name="silver_trips_cleaned",
    comment="Silver layer: Cleaned and enriched taxi trip data with parsed JSON fields and calculated metrics"
)
@dp.expect_or_drop("valid_fare", "fare_amount >= 0")
@dp.expect_or_drop("valid_distance", "trip_distance >= 0")
@dp.expect_or_drop("valid_total", "total_amount >= 0")
@dp.expect_or_drop("valid_datetime", "tpep_pickup_datetime < tpep_dropoff_datetime")
@dp.expect("reasonable_passenger_count", "passenger_count BETWEEN 0 AND 8")
def silver_trips_cleaned():
    """
    Silver layer: Clean and enrich bronze data
    - Parse _rescued_data JSON to extract VendorID and location IDs
    - Calculate trip duration
    - Apply data quality rules
    - Filter out invalid records
    """
    df = spark.readStream.table("bronze_trips")
    
    return (
        df
        # Parse JSON from _rescued_data column
        .withColumn("rescued_json", F.from_json(
            F.col("_rescued_data"),
            "VendorID INT, PULocationID INT, DOLocationID INT, _file_path STRING"
        ))
        
        # Extract fields from JSON
        .withColumn("VendorID", F.coalesce(F.col("VendorID"), F.col("rescued_json.VendorID")))
        .withColumn("PULocationID", F.coalesce(F.col("PULocationID"), F.col("rescued_json.PULocationID")))
        .withColumn("DOLocationID", F.coalesce(F.col("DOLocationID"), F.col("rescued_json.DOLocationID")))
        .withColumn("source_file", F.col("rescued_json._file_path"))
        
        # Calculate trip duration in minutes
        .withColumn("trip_duration_minutes", 
                   (F.unix_timestamp("tpep_dropoff_datetime") - 
                    F.unix_timestamp("tpep_pickup_datetime")) / 60)
        
        # Calculate fare per mile
        .withColumn("fare_per_mile", 
                   F.when(F.col("trip_distance") > 0, 
                         F.col("fare_amount") / F.col("trip_distance"))
                   .otherwise(None))
        
        # Extract date and hour components
        .withColumn("pickup_date", F.to_date("tpep_pickup_datetime"))
        .withColumn("pickup_hour", F.hour("tpep_pickup_datetime"))
        .withColumn("pickup_day_of_week", F.dayofweek("tpep_pickup_datetime"))
        
        # Select and order final columns
        .select(
            "VendorID",
            "tpep_pickup_datetime",
            "tpep_dropoff_datetime",
            "pickup_date",
            "pickup_hour",
            "pickup_day_of_week",
            "passenger_count",
            "trip_distance",
            "trip_duration_minutes",
            "RatecodeID",
            "store_and_fwd_flag",
            "PULocationID",
            "DOLocationID",
            "payment_type",
            "fare_amount",
            "extra",
            "mta_tax",
            "tip_amount",
            "tolls_amount",
            "improvement_surcharge",
            "total_amount",
            "congestion_surcharge",
            "Airport_fee",
            "cbd_congestion_fee",
            "fare_per_mile",
            "source_file"
        )
    )
