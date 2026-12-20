"""
Transformations for the simulator events: typing of the event bodies that are
not plain prices. Pure functions (DataFrame in, DataFrame out), so they can be
unit tested outside the pipeline.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from utilities.listings import LISTING_COLUMN_TYPES, METADATA_COLUMNS, cast_listing_columns, typed_column

EVENT_ENVELOPE_COLUMNS = ("event_id", "event_type", "event_ts", "listing_id")
EVENT_METADATA_COLUMNS = ("_source_file_modification_time",)

PROPERTY_STATE_COLUMNS = (
    "energy_certificate",
    "is_renewal_needed",
    "has_ac",
    "has_central_heating",
    "has_individual_heating",
    "has_fitted_wardrobes",
    "is_accessible",
)


def cast_published_listing_columns(df: DataFrame) -> DataFrame:
    """
    Type a listing_published event exactly like a CSV listing, keeping the event
    envelope. New listings have no Kaggle id, so source_listing_id is NULL.
    """
    envelope = tuple(c for c in EVENT_ENVELOPE_COLUMNS if c != "listing_id")
    return (
        df.withColumn("source_listing_id", F.lit(None).cast("string"))
        .transform(cast_listing_columns, keep=envelope + EVENT_METADATA_COLUMNS)
    )


def cast_property_update_columns(df: DataFrame) -> DataFrame:
    """
    Keep the envelope, the property state attributes with their listing types
    and the ingestion metadata of a property_updated event.
    """
    envelope = [F.col(c) for c in EVENT_ENVELOPE_COLUMNS]
    state = [typed_column(c, LISTING_COLUMN_TYPES[c]) for c in PROPERTY_STATE_COLUMNS]
    metadata = [F.col(c) for c in (*METADATA_COLUMNS, *EVENT_METADATA_COLUMNS) if c in df.columns]
    return df.select(*envelope, *state, *metadata)
