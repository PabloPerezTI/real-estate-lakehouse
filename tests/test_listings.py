"""Unit tests for the property key and the price sentinels."""

import pytest

from utilities.listings import (
    LISTING_COLUMN_TYPES,
    PROPERTY_KEY_COLUMNS,
    add_property_key,
    null_unknown_prices,
)

PROPERTY_SCHEMA = ", ".join(f"{name} {LISTING_COLUMN_TYPES[name]}" for name in PROPERTY_KEY_COLUMNS)

PROPERTY = {
    "neighborhood_id": "Neighborhood 135: San Cristóbal (1308.89 €/m2) - District 21: Villaverde",
    "street_name": "Calle Mayor",
    "street_number": "10",
    "floor": "3",
    "sq_mt_built": 80.0,
    "n_rooms": 2,
    "n_bathrooms": 1,
    "house_type_id": "HouseType 1: Pisos",
}

PRICE_SCHEMA = (
    "buy_price int, buy_price_by_area int, is_buy_price_known boolean, "
    "rent_price int, rent_price_by_area int, is_rent_price_known boolean"
)


def property_keys(spark, *properties):
    """Return the property_key of each property, in the same order."""
    df = spark.createDataFrame(list(properties), PROPERTY_SCHEMA)
    return [row.property_key for row in df.transform(add_property_key).collect()]


def test_property_key_ignores_case_and_outer_spaces(spark):
    """The same property written differently keeps the same key."""
    first, second = property_keys(spark, PROPERTY, {**PROPERTY, "street_name": "  calle MAYOR "})
    assert first == second


def test_property_key_changes_with_the_floor(spark):
    """Two flats of the same building are different properties."""
    first, second = property_keys(spark, PROPERTY, {**PROPERTY, "floor": "4"})
    assert first != second


def test_property_key_depends_on_which_attribute_is_missing(spark):
    """A missing number and a missing floor are different properties, even if the rest is equal."""
    first, second = property_keys(
        spark,
        {**PROPERTY, "street_number": None, "floor": "3"},
        {**PROPERTY, "street_number": "3", "floor": None},
    )
    assert first != second


@pytest.mark.parametrize("is_known, expected", [(True, 200000), (False, None), (None, None)])
def test_price_is_kept_only_when_its_flag_is_true(spark, is_known, expected):
    """A FALSE or NULL flag turns the price into NULL."""
    df = spark.createDataFrame([(200000, 2500, is_known, 900, 11, True)], PRICE_SCHEMA)
    row = df.transform(null_unknown_prices).first()
    assert row.buy_price == expected


def test_each_price_follows_its_own_flag(spark):
    """An unknown rent price does not remove a known buy price."""
    df = spark.createDataFrame([(200000, 2500, True, 900, 11, False)], PRICE_SCHEMA)
    row = df.transform(null_unknown_prices).first()
    assert (row.buy_price, row.buy_price_by_area) == (200000, 2500)
    assert (row.rent_price, row.rent_price_by_area) == (None, None)