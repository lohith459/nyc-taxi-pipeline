from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.table(
    name="bronze_trips",
    comment="Bronze layer: Raw NYC taxi trip data ingested from source table"
)
def bronze_trips():
    """
    Bronze layer: Ingest raw taxi trip data with minimal transformation
    Reads incrementally from the source table
    """
    return (
        spark.readStream.table("nyc_project.taxi_etl.raw")
    )
