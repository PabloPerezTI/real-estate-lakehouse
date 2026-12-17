import pyspark.pipelines as dp
from pyspark.sql.functions import col, current_timestamp

initial_load_path = spark.conf.get("initial_load_path")

LANDING_EVENTS_PATH = "s3://real-estate-lakehouse-s3/landing/events"

EVENT_SCHEMA_HINTS = {
    "price_changed": "event_ts TIMESTAMP, listing_id INTEGER, old_price INTEGER, new_price INTEGER",
    "listing_withdrawn": "event_ts TIMESTAMP, listing_id INTEGER",
    "listing_published": "event_ts TIMESTAMP, listing_id INTEGER",
    "property_updated": "event_ts TIMESTAMP, listing_id INTEGER",
}


@dp.table(name="csv_houses_madrid")
def csv_houses_madrid():
    """Initial load: the CSV as it is, plus the ingestion metadata."""
    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .load(initial_load_path)
        .select(
            "*",
            col("_metadata.file_path").alias("_source_file"),
            current_timestamp().alias("_ingested_at"),
        )
    )


def create_event_table(event_type: str, schema_hints: str) -> None:
    """
    Register a bronze streaming table that ingests one event type from its
    landing folder with Auto Loader, adding the ingestion metadata columns.
    """

    @dp.table(name=f"events_{event_type}")
    def events():
        """Raw events of one type, as they arrive in the landing zone."""
        return (
            spark.readStream
            .format("cloudFiles")
            .option("cloudFiles.format", "json")
            .option("cloudFiles.schemaHints", schema_hints)
            .load(f"{LANDING_EVENTS_PATH}/{event_type}/")
            .select(
                "*",
                col("_metadata.file_path").alias("_source_file"),
                current_timestamp().alias("_ingested_at"),
                col("_metadata.file_modification_time").alias("_source_file_modification_time"),
            )
        )


for event_type, schema_hints in EVENT_SCHEMA_HINTS.items():
    create_event_table(event_type, schema_hints)
