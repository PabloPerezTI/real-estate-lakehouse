"""
Event simulator, v2.

Simulates consecutive days of activity on the listings portal. The CSV is the
portal on day 0; every simulated day emits four event types:

    price_changed       a listing lowers its price
    listing_withdrawn   a listing is taken down
    listing_published   a new listing appears, built from a CSV row used as template
    property_updated    the state of a property changes (energy certificate, AC...)

The simulator keeps a local state (last simulated day, current prices, active
listings, new listings and property changes), so each run continues where the
previous one stopped. Every day is reproducible: the same state and day always
produce exactly the same events.

Price drops use the same generator as v1, so the days simulated with v1 can be
replayed exactly. The other event types start on the first day simulated with
v2 (state key "v2_start_day").

Usage:
    python simulator/simulate.py --days 3            # dry run: local files only, state not saved
    python simulator/simulate.py --days 3 --upload   # upload each day to S3 and save the state
"""

import argparse
import json
import math
import os
import random
import uuid
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import boto3
import pandas as pd

SEED = 42
DROP_PROBABILITY = 0.02
MIN_DROP = 0.02
MAX_DROP = 0.08

WITHDRAW_PROBABILITY = 0.003
PUBLISH_PROBABILITY = 0.003
UPDATE_PROBABILITY = 0.002
REPUBLISH_SHARE = 0.3
PUBLISH_PRICE_SPREAD = 0.10

PRICE_CHANGED = "price_changed"
LISTING_WITHDRAWN = "listing_withdrawn"
LISTING_PUBLISHED = "listing_published"
PROPERTY_UPDATED = "property_updated"
EVENT_TYPES = [PRICE_CHANGED, LISTING_WITHDRAWN, LISTING_PUBLISHED, PROPERTY_UPDATED]

LANDING_PREFIX = "landing/events"
SOURCE_ID_COLUMN = "id"
EXCLUDED_TEMPLATE_COLUMNS = {"id", "id_pisos"}

ENERGY_CERTIFICATES = ["A", "B", "C", "D", "E", "F", "G"]
STATE_ATTRIBUTES = [
    "energy_certificate",
    "is_renewal_needed",
    "has_ac",
    "has_central_heating",
    "has_individual_heating",
    "has_fitted_wardrobes",
    "is_accessible",
]


def is_true(value) -> bool:
    """Parse a CSV flag as a boolean, whether it comes as bool or as text."""
    if isinstance(value, bool):
        return value
    return str(value).strip().lower() == "true"


def to_json_value(value):
    """Convert a pandas/numpy value into a plain JSON value; NaN becomes None."""
    if value is None:
        return None
    if hasattr(value, "item"):
        value = value.item()
    if isinstance(value, float) and math.isnan(value):
        return None
    return value


def read_source(path: Path) -> pd.DataFrame:
    """
    Read the source file as CSV or Excel, depending on its extension, keeping
    every value as text: new listings must carry the values exactly as the
    source writes them ("3", not 3.0), or the same property would get a
    different property_key in silver.
    """
    if path.suffix.lower() in (".xlsx", ".xls"):
        return pd.read_excel(path, dtype=str)
    return pd.read_csv(path, dtype=str)


def load_catalog(source_path: Path) -> dict[int, dict]:
    """
    Read the source file and return every CSV row as a plain dict keyed by
    listing_id. Index columns and source ids are dropped: these rows are the
    templates for new listings and the base state of every CSV listing.
    """
    df = read_source(source_path)
    keep = [c for c in df.columns if c not in EXCLUDED_TEMPLATE_COLUMNS and not c.startswith("Unnamed")]
    catalog = {}
    for record in df.to_dict(orient="records"):
        listing_id = int(record[SOURCE_ID_COLUMN])
        catalog[listing_id] = {c: to_json_value(record[c]) for c in keep}
    return catalog


def has_known_sale_price(row: dict) -> bool:
    """True when the listing is for sale and the source declares its price as known."""
    return row.get("operation") == "sale" and is_true(row.get("is_buy_price_known")) and row.get("buy_price") is not None


def init_state(catalog: dict[int, dict], start_date: date) -> dict:
    """
    Build the initial state from the catalog: day 0 is the day before the first
    simulated day, every CSV listing is active and starts at its CSV price.
    """
    return {
        "last_simulated_day": (start_date - timedelta(days=1)).isoformat(),
        "prices": {
            str(listing_id): int(float(row["buy_price"]))
            for listing_id, row in catalog.items()
            if has_known_sale_price(row)
        },
        **v2_fields(catalog, start_date),
    }


def v2_fields(catalog: dict[int, dict], v2_start_day: date) -> dict:
    """State keys added in v2, with their values at the first v2 day."""
    return {
        "v2_start_day": v2_start_day.isoformat(),
        "next_listing_id": max(catalog) + 1,
        "active": sorted(catalog),
        "new_listings": {},
        "property_overrides": {},
    }


def load_state(state_path: Path, catalog: dict[int, dict], start_date: date) -> dict:
    """
    Load the saved state, or build the initial one if there is none yet.
    A v1 state is upgraded: v2 events start the day after its last simulated day.
    """
    if not state_path.exists():
        return init_state(catalog, start_date)
    state = json.loads(state_path.read_text(encoding="utf-8"))
    if "v2_start_day" not in state:
        first_v2_day = date.fromisoformat(state["last_simulated_day"]) + timedelta(days=1)
        state.update(v2_fields(catalog, first_v2_day))
    return state


def save_state(state: dict, state_path: Path) -> None:
    """
    Save the state atomically: write to a temporary file and then replace
    the old one, so a crash never leaves a half-written state file.
    """
    tmp_path = state_path.with_suffix(".tmp")
    tmp_path.write_text(json.dumps(state), encoding="utf-8")
    os.replace(tmp_path, state_path)


def day_rng(day: date) -> random.Random:
    """
    Return the v1 generator for a day, seeded with the global seed and the day.
    Only the price drops use it, so v1 days stay reproducible.
    """
    return random.Random(f"{SEED}-{day.isoformat()}")


def day_rng_v2(day: date) -> random.Random:
    """Return the generator for the v2 event types of a day."""
    return random.Random(f"{SEED}-{day.isoformat()}-v2")


def event_envelope(rng: random.Random, event_type: str, day: date, listing_id: int) -> dict:
    """Build the common fields of every event: id, type, time within the day and listing."""
    midnight = datetime.combine(day, datetime.min.time())
    event_time = midnight + timedelta(seconds=rng.randint(0, 86_399))
    return {
        "event_id": str(uuid.UUID(int=rng.getrandbits(128), version=4)),
        "event_type": event_type,
        "event_ts": event_time.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "listing_id": listing_id,
    }


def generate_price_drops(listings: list[tuple[int, int]], day: date, rng: random.Random) -> list[dict]:
    """
    Pure logic, no I/O: pick a random share of the listings, lower their
    price within the configured range and return one price_changed event
    per drop. Same sequence of random draws as v1.
    """
    n_drops = round(len(listings) * DROP_PROBABILITY)
    chosen = rng.sample(listings, n_drops)
    midnight = datetime.combine(day, datetime.min.time())

    events = []
    for listing_id, old_price in chosen:
        drop = rng.uniform(MIN_DROP, MAX_DROP)
        new_price = min(round(old_price * (1 - drop)), old_price - 1)
        event_time = midnight + timedelta(seconds=rng.randint(0, 86_399))
        events.append({
            "event_id": str(uuid.UUID(int=rng.getrandbits(128), version=4)),
            "event_type": PRICE_CHANGED,
            "event_ts": event_time.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "listing_id": listing_id,
            "old_price": old_price,
            "new_price": new_price,
        })
    return events


def listing_row(state: dict, catalog: dict[int, dict], listing_id: int) -> dict:
    """Return the attributes of a listing: its CSV row or the row of a simulated listing."""
    new_row = state["new_listings"].get(str(listing_id))
    return new_row if new_row is not None else catalog[listing_id]


def current_property_state(state: dict, catalog: dict[int, dict], listing_id: int) -> dict:
    """Return the current state attributes of a listing's property, after earlier updates."""
    row = listing_row(state, catalog, listing_id)
    current = {attr: row.get(attr) for attr in STATE_ATTRIBUTES}
    current.update(state["property_overrides"].get(str(listing_id), {}))
    return current


def generate_withdrawals(state: dict, day: date, rng: random.Random, excluded: set[int]) -> list[dict]:
    """
    Pick a share of the active listings and take them down. Listings with a
    price change on the same day are skipped, so nothing happens to a listing
    after it is withdrawn.
    """
    candidates = [listing_id for listing_id in state["active"] if listing_id not in excluded]
    n_withdrawals = round(len(state["active"]) * WITHDRAW_PROBABILITY)
    chosen = rng.sample(candidates, min(n_withdrawals, len(candidates)))
    return [event_envelope(rng, LISTING_WITHDRAWN, day, listing_id) for listing_id in sorted(chosen)]


def build_new_listing(template: dict, rng: random.Random) -> dict:
    """
    Build the attributes of a new listing from a CSV row. Some new listings
    re-publish the same property (physical attributes unchanged); the rest are
    a different property of the same kind (another floor and street number).
    The price moves around the template's price; sentinels and flags are kept
    as the source would send them.
    """
    row = dict(template)
    if rng.random() >= REPUBLISH_SHARE:
        row["floor"] = str(rng.randint(1, 10))
        row["street_number"] = str(rng.randint(1, 150))
    if has_known_sale_price(row):
        spread = rng.uniform(1 - PUBLISH_PRICE_SPREAD, 1 + PUBLISH_PRICE_SPREAD)
        row["buy_price"] = int(round(float(row["buy_price"]) * spread))
        if row.get("sq_mt_built") and float(row["sq_mt_built"]) > 0:
            row["buy_price_by_area"] = int(round(row["buy_price"] / float(row["sq_mt_built"])))
    return row


def generate_publications(state: dict, catalog: dict[int, dict], day: date, rng: random.Random) -> list[dict]:
    """Create new listings from random CSV templates, with new listing ids."""
    n_publications = round(len(state["active"]) * PUBLISH_PROBABILITY)
    template_ids = sorted(catalog)
    events = []
    for offset in range(n_publications):
        listing_id = state["next_listing_id"] + offset
        template = catalog[rng.choice(template_ids)]
        row = build_new_listing(template, rng)
        events.append({**event_envelope(rng, LISTING_PUBLISHED, day, listing_id), **row})
    return events


def generate_property_updates(state: dict, catalog: dict[int, dict], day: date, rng: random.Random, excluded: set[int]) -> list[dict]:
    """
    Pick a share of the active listings and change one or two state attributes
    of their property. Each event carries the full state after the change, so
    every event is a complete version of those attributes.
    """
    candidates = [listing_id for listing_id in state["active"] if listing_id not in excluded]
    n_updates = round(len(state["active"]) * UPDATE_PROBABILITY)
    chosen = rng.sample(candidates, min(n_updates, len(candidates)))

    events = []
    for listing_id in sorted(chosen):
        current = current_property_state(state, catalog, listing_id)
        for attr in rng.sample(STATE_ATTRIBUTES, rng.randint(1, 2)):
            if attr == "energy_certificate":
                options = [c for c in ENERGY_CERTIFICATES if c != current[attr]]
                current[attr] = rng.choice(options)
            else:
                current[attr] = not is_true(current[attr])
        events.append({**event_envelope(rng, PROPERTY_UPDATED, day, listing_id), **current})
    return events


def simulate_day(state: dict, catalog: dict[int, dict], day: date) -> dict[str, list[dict]]:
    """
    Generate every event of one day. The order is fixed: price drops,
    withdrawals, publications, property updates. Returns the events by type,
    each list sorted by event time. Does not touch the state.
    """
    listings = sorted((int(k), v) for k, v in state["prices"].items())
    price_drops = generate_price_drops(listings, day, day_rng(day))
    events = {PRICE_CHANGED: price_drops}

    if day >= date.fromisoformat(state["v2_start_day"]):
        rng = day_rng_v2(day)
        dropped = {e["listing_id"] for e in price_drops}
        withdrawals = generate_withdrawals(state, day, rng, dropped)
        withdrawn = {e["listing_id"] for e in withdrawals}
        events[LISTING_WITHDRAWN] = withdrawals
        events[LISTING_PUBLISHED] = generate_publications(state, catalog, day, rng)
        events[PROPERTY_UPDATED] = generate_property_updates(state, catalog, day, rng, withdrawn)

    for event_list in events.values():
        event_list.sort(key=lambda e: e["event_ts"])
    return events


def apply_events(state: dict, events: dict[str, list[dict]], day: date) -> None:
    """Update the state with the events of a day and move the last simulated day."""
    for event in events.get(PRICE_CHANGED, []):
        state["prices"][str(event["listing_id"])] = event["new_price"]

    for event in events.get(LISTING_WITHDRAWN, []):
        state["prices"].pop(str(event["listing_id"]), None)
    withdrawn = {e["listing_id"] for e in events.get(LISTING_WITHDRAWN, [])}
    if withdrawn:
        state["active"] = [listing_id for listing_id in state["active"] if listing_id not in withdrawn]

    envelope_fields = {"event_id", "event_type", "event_ts", "listing_id"}
    for event in events.get(LISTING_PUBLISHED, []):
        listing_id = event["listing_id"]
        row = {k: v for k, v in event.items() if k not in envelope_fields}
        state["new_listings"][str(listing_id)] = row
        state["active"].append(listing_id)
        state["next_listing_id"] = max(state["next_listing_id"], listing_id + 1)
        if has_known_sale_price(row):
            state["prices"][str(listing_id)] = int(float(row["buy_price"]))

    for event in events.get(PROPERTY_UPDATED, []):
        state["property_overrides"][str(event["listing_id"])] = {attr: event[attr] for attr in STATE_ATTRIBUTES}

    state["last_simulated_day"] = day.isoformat()


def build_file_name(event_type: str, day: date, run_id: str) -> str:
    """
    Build a file name that is unique per run, so files in the landing zone
    are never overwritten (the landing zone is append-only).
    """
    return f"{event_type}_{day.isoformat()}_run-{run_id}.jsonl"


def write_jsonl(events: list[dict], path: Path) -> None:
    """Write one event per line, not indented (JSON Lines)."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as f:
        for event in events:
            f.write(json.dumps(event, ensure_ascii=False, separators=(",", ":")) + "\n")


def upload_to_s3(local_path: Path, event_type: str, bucket: str, profile: str) -> str:
    """
    Upload the file to landing/events/<event_type>/ using the given AWS CLI
    profile. Credentials are read from the local AWS configuration, never
    from the code. Returns the S3 URI of the uploaded object.
    """
    key = f"{LANDING_PREFIX}/{event_type}/{local_path.name}"
    s3 = boto3.Session(profile_name=profile).client("s3")
    s3.upload_file(str(local_path), bucket, key)
    return f"s3://{bucket}/{key}"


def main() -> None:
    """
    Simulate the next N days. For each day: generate the events, write one
    file per event type, upload them and only then save the state. Without
    --upload the run is a dry run and the saved state is left untouched.
    """
    parser = argparse.ArgumentParser(description="Simulate consecutive days of portal activity.")
    parser.add_argument("--source", default="data/raw_houses_madrid.csv", help="Path to the source file (CSV or Excel)")
    parser.add_argument("--start-date", default="2026-01-01", help="First simulated day, used only when there is no state yet")
    parser.add_argument("--days", type=int, default=1, help="Number of days to simulate")
    parser.add_argument("--state", default="simulator/state.json", help="Path to the state file")
    parser.add_argument("--out-dir", default="simulator/output", help="Local output folder")
    parser.add_argument("--upload", action="store_true", help="Upload to S3 and save the state")
    parser.add_argument("--bucket", default="real-estate-lakehouse-s3", help="Landing zone bucket")
    parser.add_argument("--profile", default="real-estate", help="AWS CLI profile used for the upload")
    args = parser.parse_args()

    catalog = load_catalog(Path(args.source))
    state_path = Path(args.state)
    state = load_state(state_path, catalog, date.fromisoformat(args.start_date))
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")

    for _ in range(args.days):
        day = date.fromisoformat(state["last_simulated_day"]) + timedelta(days=1)
        events = simulate_day(state, catalog, day)

        summary = []
        for event_type, event_list in events.items():
            if not event_list:
                continue
            out_path = Path(args.out_dir) / build_file_name(event_type, day, run_id)
            write_jsonl(event_list, out_path)
            if args.upload:
                upload_to_s3(out_path, event_type, args.bucket, args.profile)
            summary.append(f"{event_type}={len(event_list)}")

        apply_events(state, events, day)
        if args.upload:
            save_state(state, state_path)
        print(f"{day}: " + ", ".join(summary))

    if not args.upload:
        print("Dry run: state not saved.")


if __name__ == "__main__":
    main()
