from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.materialized_view(
    name="gold_payment_analysis",
    comment="Gold layer: Revenue analysis by payment type",
    cluster_by=["payment_type"]
)
def gold_payment_analysis():
    """
    Gold layer: Payment type analysis
    Analyzes revenue, tips, and trip patterns by payment method
    """
    return (
        spark.read.table("silver_trips_cleaned")
        .groupBy("payment_type")
        .agg(
            F.count("*").alias("total_trips"),
            F.sum("total_amount").alias("total_revenue"),
            F.avg("total_amount").alias("avg_fare"),
            F.sum("tip_amount").alias("total_tips"),
            F.avg("tip_amount").alias("avg_tip"),
            (F.sum("tip_amount") / F.sum("total_amount") * 100).alias("tip_percentage"),
            F.avg("trip_distance").alias("avg_distance")
        )
        .orderBy(F.desc("total_revenue"))
    )
