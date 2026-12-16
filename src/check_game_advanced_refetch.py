#!/usr/bin/env python3
"""Refuse a per-game advanced re-fetch that LOSES what is already committed.

Why this exists. `data/raw/game_advanced_<year>.csv` for 2001-2025 was written
before CFBD's `/stats/game/advanced` carried the rushing/passing splits, so
widening those seasons means fetching each one again and replacing the file
whole. A provider that answers a 2003 request with fewer games than it did
years ago would then delete real measurements, and nothing downstream could
tell: the Elo engine would simply take its fallback path for the games that
vanished, and every count on the site would quietly drop.

So the new file is checked against the old one before it is committed:

  * a (game_id, team) pair the old file had and the new one does not is a LOSS
    and fails the check;
  * a headline value that changed is reported, not refused -- the provider does
    recompute, and a number moving is a fact worth printing rather than a
    reason to keep the older copy;
  * new pairs and new columns are what the re-fetch is for.

Usage:
    python src/check_game_advanced_refetch.py OLD.csv NEW.csv
"""
from __future__ import annotations

import argparse
import csv
import sys
from pathlib import Path
from typing import Dict, Tuple

# The four the archive has always carried. The splits are not compared,
# because the old file does not have them -- that is the point of the refetch.
HEADLINE = ["off_plays", "off_ppa", "off_success_rate", "off_explosiveness"]


def read_rows(path: Path) -> Dict[Tuple[str, str], dict]:
    """{(game_id, team): row}. A row without both keys cannot be compared."""
    if not path.exists():
        return {}
    with path.open(encoding="utf-8") as handle:
        rows = {}
        for row in csv.DictReader(handle):
            game_id, team = (row.get("game_id") or "").strip(), (row.get("team") or "").strip()
            if game_id and team:
                rows[(game_id, team)] = row
        return rows


def _number(value):
    try:
        return round(float(value), 6)
    except (TypeError, ValueError):
        return None


def compare(old: dict, new: dict) -> dict:
    """What the re-fetch would do to the committed file."""
    lost = sorted(set(old) - set(new))
    gained = sorted(set(new) - set(old))
    changed = []
    for key in sorted(set(old) & set(new)):
        for column in HEADLINE:
            before, after = _number(old[key].get(column)), _number(new[key].get(column))
            if before != after:
                changed.append((key, column, old[key].get(column), new[key].get(column)))
    split_columns = sorted(c for c in (next(iter(new.values())) if new else {})
                           if c.startswith(("off_rush_", "off_pass_", "def_rush_", "def_pass_")))
    splits_reported = sum(
        1 for row in new.values()
        if any(row.get(c) not in (None, "") for c in split_columns))
    return {"old": len(old), "new": len(new), "lost": lost, "gained": gained,
            "changed": changed, "split_columns": split_columns,
            "team_games_with_splits": splits_reported}


def report(result: dict, season: str = "") -> str:
    lines = [f"{season or 'season'}: {result['old']:,} team-games committed, "
             f"{result['new']:,} returned "
             f"({len(result['gained']):,} new, {len(result['lost']):,} lost)"]
    # A season CFBD cannot split still comes back with the columns, all blank,
    # because the fetcher writes every column it knows. "Returned the columns"
    # is therefore not the question; "reported a value in one" is.
    if result["team_games_with_splits"]:
        lines.append(f"  split columns: {len(result['split_columns'])}; "
                     f"{result['team_games_with_splits']:,} team-games report one")
    else:
        lines.append("  no rushing/passing splits reported for this season")
    if result["changed"]:
        lines.append(f"  {len(result['changed']):,} headline values changed "
                     "(the provider recomputed; kept)")
        for key, column, before, after in result["changed"][:5]:
            lines.append(f"    game {key[0]} {key[1]} {column}: {before} -> {after}")
    if result["lost"]:
        lines.append(f"  REFUSED: {len(result['lost']):,} team-games would be deleted")
        for game_id, team in result["lost"][:5]:
            lines.append(f"    game {game_id} {team}")
    return "\n".join(lines)


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("old", type=Path, help="the committed CSV")
    parser.add_argument("new", type=Path, help="the freshly fetched CSV")
    parser.add_argument("--season", default="", help="shown in the report")
    args = parser.parse_args(argv)
    result = compare(read_rows(args.old), read_rows(args.new))
    print(report(result, args.season))
    return 1 if result["lost"] else 0


if __name__ == "__main__":
    sys.exit(main())
