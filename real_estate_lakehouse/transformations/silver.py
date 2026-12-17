import pyspark.pipelines as dp
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from utilities.events import cast_property_update_columns, cast_published_listing_columns
from utilities.listings import add_property_key, cast_listing_columns, null_unknown_prices
from utilities.quality import failed_rules
from utilities.rules.event_rules import (
    EVENT_CRITICAL_RULES,
    EVENT_QUARANTINE_RULES,
    EVENT_WARNING_RULES,
    LISTING_PUBLICATION_CRITICAL_RULES,
    LISTING_PUBLICATION_QUARANTINE_RULES,
)
from utilities.rules.listings_rules import LISTING_CRITICAL_RULES, LISTING_QUARANTINE_RULES, LISTING_WARNING_RULES
from utilities.rules.price_changes_rules import (
    PRICE_CHANGE_CRITICAL_RULES,
    PRICE_CHANGE_QUARANTINE_RULES,
    PRICE_CHANGE_WARNING_RULES,
)


def create_quality_tables(name: str, source, critical: dict, quarantine: dict, warning: dict) -> None:
    """
    Register the quarantine pattern for one silver source: a temporary view
    <name>_evaluated with the expectations and a failed_rules column, the valid
    rows in silver.<name> and the rejected rows in silver.<name>_quarantine.
    """

    @dp.temporary_view(name=f"{name}_evaluated")
    @dp.expect_all({**quarantine, **warning})
    @dp.expect_all_or_fail(critical)
    def evaluated():
        """The source rows, each tagged with the quarantine rules it breaks."""
        return source().withColumn("failed_rules", failed_rules(quarantine))

    @dp.table(name=f"silver.{name}")
    def valid():
        """Rows that pass every quarantine rule."""
        return (
            spark.readStream.table(f"{name}_evaluated")
            .filter(F.size("failed_rules") == 0)
            .drop("failed_rules")
        )

    @dp.table(name=f"silver.{name}_quarantine")
    def rejected():
        """Rows that break at least one quarantine rule, with the rules they break."""
        return spark.readStream.table(f"{name}_evaluated").filter(F.size("failed_rules") > 0)


def listings_source() -> DataFrame:
    """CSV listings, typed, with unknown prices as NULL and their property_key."""
    return (
        spark.readStream.table("csv_houses_madrid")
        .transform(cast_listing_columns)
        .transform(null_unknown_prices)
        .transform(add_property_key)
    )


def price_changes_source() -> DataFrame:
    """Price change events, deduplicated by event_id."""
    return spark.readStream.table("events_price_changed").dropDuplicates(["event_id"])


def listing_publications_source() -> DataFrame:
    """New listings from the simulator, cleaned exactly like the CSV listings."""
    return (
        spark.readStream.table("events_listing_published")
        .dropDuplicates(["event_id"])
        .transform(cast_published_listing_columns)
        .transform(null_unknown_prices)
        .transform(add_property_key)
    )


def listing_withdrawals_source() -> DataFrame:
    """Listing withdrawal events, deduplicated by event_id."""
    return spark.readStream.table("events_listing_withdrawn").dropDuplicates(["event_id"])


def property_updates_source() -> DataFrame:
    """Property state changes, deduplicated by event_id and typed."""
    return (
        spark.readStream.table("events_property_updated")
        .dropDuplicates(["event_id"])
        .transform(cast_property_update_columns)
    )


create_quality_tables(
    "listings", listings_source,
    LISTING_CRITICAL_RULES, LISTING_QUARANTINE_RULES, LISTING_WARNING_RULES,
)
create_quality_tables(
    "price_changes", price_changes_source,
    PRICE_CHANGE_CRITICAL_RULES, PRICE_CHANGE_QUARANTINE_RULES, PRICE_CHANGE_WARNING_RULES,
)
create_quality_tables(
    "listing_publications", listing_publications_source,
    LISTING_PUBLICATION_CRITICAL_RULES, LISTING_PUBLICATION_QUARANTINE_RULES, EVENT_WARNING_RULES,
)
create_quality_tables(
    "listing_withdrawals", listing_withdrawals_source,
    EVENT_CRITICAL_RULES, EVENT_QUARANTINE_RULES, EVENT_WARNING_RULES,
)
create_quality_tables(
    "property_updates", property_updates_source,
    EVENT_CRITICAL_RULES, EVENT_QUARANTINE_RULES, EVENT_WARNING_RULES,
)
