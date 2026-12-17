"""
Rebuild the simulator state up to a given day by replaying every day from the
CSV. Event generation is deterministic per day, so the rebuilt state matches
the one saved by the original runs. Nothing is written to the landing zone and
no event files are created.

Days before --v2-start-day are replayed as v1 (price drops only). Pass the
"v2_start_day" of the lost state; omit it if every replayed day was a v1 day.

Usage:
    python simulator/rebuild_state.py --until-day 2026-01-05
    python simulator/rebuild_state.py --until-day 2026-01-20 --v2-start-day 2026-01-09
"""

import argparse
from datetime import date, timedelta
from pathlib import Path

from simulate import apply_events, init_state, load_catalog, save_state, simulate_day, v2_fields


def main() -> None:
    """Replay the days from --start-date to --until-day and save the resulting state."""
    parser = argparse.ArgumentParser(description="Rebuild the simulator state by replaying days.")
    parser.add_argument("--source", default="data/raw_houses_madrid.csv", help="Path to the source file")
    parser.add_argument("--start-date", default="2026-01-01", help="First simulated day of the original runs")
    parser.add_argument("--until-day", required=True, help="Last day to include in the rebuilt state")
    parser.add_argument("--v2-start-day", help="First day simulated with v2 in the original runs")
    parser.add_argument("--state", default="simulator/state.json", help="Path to the state file")
    args = parser.parse_args()

    catalog = load_catalog(Path(args.source))
    start = date.fromisoformat(args.start_date)
    until = date.fromisoformat(args.until_day)
    v2_start = date.fromisoformat(args.v2_start_day) if args.v2_start_day else until + timedelta(days=1)

    state = init_state(catalog, start)
    state.update(v2_fields(catalog, v2_start))

    day = start
    while day <= until:
        apply_events(state, simulate_day(state, catalog, day), day)
        day += timedelta(days=1)

    save_state(state, Path(args.state))
    print(f"State rebuilt up to {state['last_simulated_day']} (v2 from {state['v2_start_day']})")


if __name__ == "__main__":
    main()
