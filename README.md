# NYC Taxi ETL Pipeline

A production-grade Bronze → Silver → Gold data pipeline for NYC taxi trip data built with Databricks Lakeflow Spark Declarative Pipelines.

## Architecture

This pipeline implements a medallion architecture pattern:

### 🥉 Bronze Layer
- **bronze_trips**: Raw taxi trip data ingested incrementally from source table

### 🥈 Silver Layer
- **silver_trips_cleaned**: Cleaned and enriched data with:
  - Parsed JSON fields (VendorID, location IDs from `_rescued_data`)
  - Calculated metrics (trip duration, fare per mile)
  - Extracted date/time components
  - Data quality validations (positive fares, valid distances, logical timestamps)

### 🥇 Gold Layer (Business Analytics)
- **gold_daily_trip_stats**: Daily aggregated metrics (trips, revenue, averages)
- **gold_hourly_demand**: Hourly pickup patterns for demand forecasting
- **gold_payment_analysis**: Revenue breakdown by payment type
- **gold_popular_locations**: Top pickup and dropoff locations with activity metrics

## Data Quality

The pipeline enforces data quality rules at the Silver layer:
- ✅ Fare amounts must be non-negative
- ✅ Trip distances must be non-negative
- ✅ Total amounts must be non-negative
- ✅ Pickup time must be before dropoff time
- ⚠️ Passenger count should be between 0-8 (warning only)

## Technologies

- **Databricks Lakeflow Spark Declarative Pipelines** (Python)
- **Delta Lake** for storage
- **Unity Catalog** (catalog: `nyc_project`, schema: `taxi_etl`)
- **Streaming Tables** for Bronze/Silver layers (incremental processing)
- **Materialized Views** for Gold layer (aggregations)

## Pipeline Structure

```
transformations/
├── bronze/
│   └── bronze_trips.py          # Raw data ingestion
├── silver/
│   └── silver_trips_cleaned.py  # Data cleaning & enrichment
└── gold/
    ├── gold_daily_trip_stats.py # Daily aggregations
    ├── gold_hourly_demand.py    # Hourly demand patterns
    ├── gold_payment_analysis.py # Payment type analysis
    └── gold_popular_locations.py# Location popularity
```

## Getting Started

### Prerequisites
- Databricks workspace with Unity Catalog enabled
- Source data in `nyc_project.taxi_etl.raw` table
- Permissions to create tables in `nyc_project.taxi_etl` schema

### Deployment

1. Create a new Lakeflow Spark Declarative Pipeline in Databricks
2. Configure pipeline settings:
   - **Catalog**: `nyc_project`
   - **Schema**: `taxi_etl`
   - **Mode**: Serverless (recommended) or Classic compute
3. Add all files from `transformations/` directory
4. Run the pipeline

### Running the Pipeline

```bash
# Start pipeline update (processes all data)
databricks pipelines start-update --pipeline-id <pipeline-id>

# Monitor pipeline status
databricks pipelines get --pipeline-id <pipeline-id>
```

## Query Examples

```sql
-- Daily revenue trends
SELECT pickup_date, total_revenue, total_trips
FROM nyc_project.taxi_etl.gold_daily_trip_stats
ORDER BY pickup_date DESC
LIMIT 30;

-- Peak demand hours
SELECT pickup_hour, total_pickups, avg_fare
FROM nyc_project.taxi_etl.gold_hourly_demand
ORDER BY total_pickups DESC;

-- Payment preferences
SELECT payment_type, total_trips, total_revenue, tip_percentage
FROM nyc_project.taxi_etl.gold_payment_analysis;

-- Busiest locations
SELECT location_id, pickup_count, dropoff_count, total_activity
FROM nyc_project.taxi_etl.gold_popular_locations
ORDER BY total_activity DESC
LIMIT 20;
```

## Features

- ✨ **Incremental Processing**: Streaming tables for efficient data processing
- 🔍 **Data Quality**: Built-in expectations and validations
- 📊 **Business Metrics**: Pre-computed aggregations for fast analytics
- 🏗️ **Scalable**: Serverless compute handles any data volume
- 🔄 **Real-time**: Continuous processing of new data

## Monitoring

- View pipeline runs and lineage in Databricks UI
- Check data quality metrics in the pipeline event log
- Monitor table sizes and refresh times

## License

MIT License

## Author

Built with ❤️ using Databricks
