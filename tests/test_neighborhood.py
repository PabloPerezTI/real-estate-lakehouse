"""Unit tests for the parsing of neighborhood_id."""

from pyspark.testing import assertDataFrameEqual

from utilities.neighborhood import NEIGHBORHOOD_COLUMNS, add_neighborhood_columns

NEIGHBORHOOD_SCHEMA = (
    "neighborhood_code int, neighborhood_name string, avg_price_per_sqm_eur double, "
    "district_code int, district_name string"
)


def parse(spark, neighborhood_id):
    """Run the function on a single neighborhood_id and keep only the parsed columns."""
    df = spark.createDataFrame([(neighborhood_id,)], "neighborhood_id string")
    return df.transform(add_neighborhood_columns).select(*NEIGHBORHOOD_COLUMNS)


def test_every_part_is_parsed(spark):
    """Each part of the text ends up in its own column, with its type."""
    actual = parse(spark, "Neighborhood 135: San Cristóbal (1308.89 €/m2) - District 21: Villaverde")
    expected = spark.createDataFrame([(135, "San Cristóbal", 1308.89, 21, "Villaverde")], NEIGHBORHOOD_SCHEMA)
    assertDataFrameEqual(actual, expected)


def test_district_name_with_a_hyphen_is_kept_whole(spark):
    """The hyphen that separates neighborhood and district can also be part of a name."""
    row = parse(spark, "Neighborhood 89: Valdezarza (3500 €/m2) - District 9: Moncloa - Aravaca").first()
    assert row.district_name == "Moncloa - Aravaca"


def test_text_that_does_not_match_becomes_null(spark):
    """Unknown formats give NULL in every column, never an error or an empty string."""
    actual = parse(spark, "unknown format")
    expected = spark.createDataFrame([(None, None, None, None, None)], NEIGHBORHOOD_SCHEMA)
    assertDataFrameEqual(actual, expected)