#!/usr/bin/env python3
"""Load the promoted 1869-1979 archive into the games table.

WHAT GETS LOADED. Only the rows the promotion marked `rateable`: both
sides major-college in that season on the provider's own contemporary
evidence, and both scores present. The games table is what every rating
in this project reads, so a row reaching it is a claim that the game
counts, and a game played against a school nobody classified is not that
claim. The rest of the archive stays in data/raw/historical, shown but
not rated, and is loaded for display separately.

WHY A SECOND LOADER. The modern path fetches a season and writes it; this
one fetches nothing, because api.collegefootballdata.com is unreachable
from the containers this repository is worked in and the archive is
already committed. The two also disagree about what an unresolvable
school means: the modern loader skips one as a non-FBS opponent, and here
it is an error, because every school in a rateable game was given a row
on purpose and a missing one means that list has gone stale.

NO OVERTIME. College football had no overtime rule until 1996, so every
game in this range ends as it stands, tie included. went_ot is 0 and that
is a fact about the era, not a default.
"""
from __future__ import annotations

import argparse
import csv
import sqlite3
from datetime import datetime
from pathlib import Path

from team_identity import resolve_database_name

FIRST, LAST = 1869, 1979
ARCHIVE = Path("data/raw/historical")
DB_PATH = Path("db/league.db")


def seasons_in(directory: Path, first=FIRST, last=LAST):
    for path in sorted(directory.glob("games_*.csv")):
        try:
            season = int(path.stem.split("_")[1])
        except (IndexError, ValueError):
            continue
        if first <= season <= last:
            yield season, path


def team_id(cur, name, season):
    canonical = resolve_database_name(cur, name)
    if not canonical:
        raise ValueError(
            f"No team for '{name}' ({season}). Every school in a rateable "
            "game is listed in data/reference/historical_programs.csv; "
            "rebuild the database, or add the school there.")
    row = cur.execute("SELECT team_id FROM teams WHERE team_name = ?",
                      (canonical,)).fetchone()
    if not row:
        raise ValueError(f"Resolved '{name}' to '{canonical}', which has no row")
    return row[0]


def phase_of(season_type):
    """A postseason game in this era is a bowl. There was no playoff."""
    return "regular" if (season_type or "").strip().lower() == "regular" \
        else "bowl"


def ensure_venue_column(cur):
    """The same additive migration the modern loader makes.

    `venue_text` is not in sql/schema.sql: load_games.py adds it when it
    runs. Relying on that would make this loader work only on a database
    a modern season had already been loaded into, and fail on a freshly
    bootstrapped one -- a dependency nothing states and nothing checks.
    """
    if "venue_text" not in {row[1] for row
                            in cur.execute("PRAGMA table_info(games)")}:
        cur.execute("ALTER TABLE games ADD COLUMN venue_text TEXT")


def load(conn, directory=ARCHIVE, first=FIRST, last=LAST):
    if first < FIRST or last > LAST or last < first:
        raise ValueError("The historical archive is 1869-1979")
    cur = conn.cursor()
    ensure_venue_column(cur)
    inserted = already = skipped = 0
    for season, path in seasons_in(Path(directory), first, last):
        with path.open() as handle:
            for row in csv.DictReader(handle):
                if str(row.get("rateable", "")).strip() != "1":
                    skipped += 1
                    continue
                date = (row.get("date") or "").strip()
                datetime.strptime(date, "%Y-%m-%d")
                week_raw = (row.get("week") or "").strip()
                neutral = (row.get("neutral_site") or "").strip()
                # Not INSERT OR IGNORE: that swallows a CHECK failure as
                # readily as a repeated id, and a row silently refused for
                # a bad value would be counted as one already present.
                try:
                    cur.execute(
                        """INSERT INTO games (
                           game_id, season_year, week, home_team_id,
                           away_team_id, home_score, away_score, went_ot,
                           is_playoff, is_nit, game_date, neutral_site,
                               game_phase, game_phase_check, venue_text)
                           VALUES (?,?,?,?,?,?,?,?,0,0,?,?,?,NULL,?)""",
                        (int(row["source_game_id"]), season,
                         int(week_raw) if week_raw else 0,
                         team_id(cur, row["home_name_raw"], season),
                         team_id(cur, row["away_name_raw"], season),
                         int(row["home_score"]), int(row["away_score"]),
                         0, date, int(neutral) if neutral else 0,
                         phase_of(row.get("season_type")),
                         (row.get("venue") or "").strip() or None))
                except sqlite3.IntegrityError:
                    # A repeated id is tolerable only where the row already
                    # there is THIS game. A modern CFBD id that happened to
                    # collide with an archive id would otherwise be counted as
                    # already present and the archive game lost in silence.
                    # No such collision exists today, which is exactly when a
                    # guard is cheap to add.
                    present = cur.execute(
                        "SELECT season_year FROM games WHERE game_id = ?",
                        (int(row["source_game_id"]),)).fetchone()
                    if not present or present[0] != season:
                        raise
                    already += 1
                else:
                    inserted += 1
    conn.commit()
    return {"inserted": inserted, "already_present": already,
            "not_rateable": skipped}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", type=Path, default=DB_PATH)
    parser.add_argument("--dir", type=Path, default=ARCHIVE)
    parser.add_argument("--start", type=int, default=FIRST)
    parser.add_argument("--end", type=int, default=LAST)
    args = parser.parse_args()
    if not args.dir.exists():
        raise SystemExit(
            f"No promoted archive at {args.dir}. Run the "
            "'Promote historical games (1869-1979)' workflow first.")
    conn = sqlite3.connect(args.db)
    counts = load(conn, args.dir, args.start, args.end)
    conn.close()
    print(f"Historical games {args.start}-{args.end}: "
          f"{counts['inserted']} inserted, "
          f"{counts['already_present']} already present, "
          f"{counts['not_rateable']} archived but not rated")


if __name__ == "__main__":
    main()
