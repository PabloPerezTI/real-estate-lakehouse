import pyspark.pipelines as dp
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from utilities.neighborhood import add_neighborhood_columns, NEIGHBORHOOD_COLUMNS

INITIAL_LOAD_TS = "2025-12-31 00:00:00"

PHYSICAL_COLUMNS = [
    "neighborhood_code",
    "street_name",
    "street_number",
    "floor",
    "sq_mt_built",
    "n_rooms",
    "n_bathrooms",
    "house_type_id",
    "built_year",
]

BUILDING_COLUMNS = [
    "has_lift",
    "has_garden",
    "has_pool",
    "has_terrace",
    "has_balcony",
    "has_storage_room",
    "has_green_zones",
    "has_parking",
]

STATE_COLUMNS = [
    "energy_certificate",
    "is_renewal_needed",
    "has_ac",
    "has_central_heating",
    "has_individual_heating",
    "has_fitted_wardrobes",
    "is_accessible",
]

VERSION_COLUMNS = ["property_key", "listing_id", "change_ts", *PHYSICAL_COLUMNS, *BUILDING_COLUMNS, *STATE_COLUMNS]

def listing_keys() -> DataFrame:
    """
    Lookup of the keys of every known listing, from the CSV and from new publications: its property_key and its neighborhood_code.
    """
    return (
        spark.read.table("silver.listings").select("listing_id", "property_key", "neighborhood_id")
        .unionByName(spark.read.table("silver.listing_publications").select("listing_id", "property_key", "neighborhood_id"))
        .transform(add_neighborhood_columns)
        .select("listing_id", "property_key", "neighborhood_code")
    )


@dp.temporary_view(name="property_versions")
def property_versions():
    """
    One row per known state of a property. CSV listings are
    the state on day 0 (INITIAL_LOAD_TS); new listings and property updates carry
    their event time. Property updates only carry the state attributes, so their
    property_key comes from the listing they belong to and the other columns are NULL.
    """
    initial = (
        spark.readStream.table("silver.listings")
        .withColumn("change_ts", F.to_timestamp(F.lit(INITIAL_LOAD_TS)))
        .transform(add_neighborhood_columns)
        .select(*VERSION_COLUMNS)
    )
    published = (
        spark.readStream.table("silver.listing_publications")
        .withColumn("change_ts", F.col("event_ts"))
        .transform(add_neighborhood_columns)
        .select(*VERSION_COLUMNS)
    )
    updated = (
        spark.readStream.table("silver.property_updates")
        .join(listing_keys(), "listing_id")
        .withColumn("change_ts", F.col("event_ts"))
        .select("property_key", "listing_id", "change_ts", *STATE_COLUMNS)
    )
    return initial.unionByName(published).unionByName(updated, allowMissingColumns=True)


dp.create_streaming_table("gold.dim_property")

dp.create_auto_cdc_flow(
    target="gold.dim_property",
    source="property_versions",
    keys=["property_key"],
    sequence_by=F.struct("change_ts", "listing_id"),
    stored_as_scd_type=2,
    ignore_null_updates=True,
    track_history_column_list=STATE_COLUMNS,
    except_column_list=["change_ts","listing_id"]
)

@dp.materialized_view(name="gold.dim_neighborhood")
def dim_neighborhood():
    """One row per neighborhood, parsed from the neighborhood_id of every known listing."""
    initial = spark.read.table("silver.listings").select("neighborhood_id")
    published = spark.read.table("silver.listing_publications").select("neighborhood_id")
    df = initial.unionByName(published).distinct().transform(add_neighborhood_columns).select(*NEIGHBORHOOD_COLUMNS)
    return df


@dp.table(name="gold.fact_price_changes")
@dp.expect("has_property_key","property_key IS NOT NULL")
def fact_price_changes():
    """
    One row per listing price change, with the keys of its property,
    neighborhood and date. Changes of listings not found in silver keep
    NULL keys instead of being dropped.
    """
    fact_price_changes = (
        spark.readStream.table("silver.price_changes")
        .join(listing_keys(), "listing_id", how="left")
        .select("event_id","listing_id","property_key",
                F.col("old_price").alias("old_price_eur"),
                F.col("new_price").alias("new_price_eur"),
                (F.col("new_price") - F.col("old_price")).alias("price_change_eur"),
                F.coalesce(F.date_format("event_ts", "yyyyMMdd").cast("int"), F.lit(-1)).alias("date_key"),
                "neighborhood_code","event_ts")
    )

    return fact_price_changes