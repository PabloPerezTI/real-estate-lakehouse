"""Contract checks on the data quality rules of the silver tables."""

import pytest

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

SILVER_RULES = {
    "listings": (LISTING_CRITICAL_RULES, LISTING_QUARANTINE_RULES, LISTING_WARNING_RULES),
    "price_changes": (PRICE_CHANGE_CRITICAL_RULES, PRICE_CHANGE_QUARANTINE_RULES, PRICE_CHANGE_WARNING_RULES),
    "listing_publications": (LISTING_PUBLICATION_CRITICAL_RULES, LISTING_PUBLICATION_QUARANTINE_RULES, EVENT_WARNING_RULES),
    "listing_withdrawals": (EVENT_CRITICAL_RULES, EVENT_QUARANTINE_RULES, EVENT_WARNING_RULES),
    "property_updates": (EVENT_CRITICAL_RULES, EVENT_QUARANTINE_RULES, EVENT_WARNING_RULES),
}


@pytest.mark.parametrize("dataset", SILVER_RULES)
def test_rule_names_are_unique_per_dataset(dataset):
    """SDP fails if the same expectation name is declared twice for one dataset."""
    names = [name for group in SILVER_RULES[dataset] for name in group]
    assert len(names) == len(set(names))