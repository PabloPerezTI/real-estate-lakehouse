"""
Data quality rules for the silver event tables. Every event shares the
envelope rules; listing publications also follow the listing rules, because
they carry a full listing.
"""

from utilities.rules.listings_rules import LISTING_CRITICAL_RULES, LISTING_QUARANTINE_RULES

EVENT_CRITICAL_RULES = {
    "has_event_id": "event_id IS NOT NULL",
}

EVENT_QUARANTINE_RULES = {
    "has_listing_id": "listing_id IS NOT NULL",
    "has_event_ts": "event_ts IS NOT NULL",
}

EVENT_WARNING_RULES = {
    "no_rescued_data": "_rescued_data IS NULL",
}

LISTING_PUBLICATION_CRITICAL_RULES = {**EVENT_CRITICAL_RULES, **LISTING_CRITICAL_RULES}
LISTING_PUBLICATION_QUARANTINE_RULES = {
    "has_event_ts": "event_ts IS NOT NULL",
    **LISTING_QUARANTINE_RULES,
}