#!/usr/bin/env python3
"""
Bootstraps a fresh db/league.db from:
  1) sql/schema.sql (core entity tables)
  2) teams + team_aliases + team_membership_by_season, seeded from the
     existing db/league_backup_before_playoff_migration.db (which already
     has 138 teams and 2014-2025 conference membership from a prior CFBD pull)
  3) A small set of manually-triaged additions/aliases needed to resolve
     every team name that appears in data/raw/games_2010.csv .. games_2025.csv
     but wasn't in that backup's 138 teams -- found by diffing CSV team
     names against the backup's teams+aliases. See NEW_TEAMS / NEW_ALIASES
     below for exactly what and why.

Does NOT populate team_membership_by_season for 2010-2013 -- the backup
only has 2014-2025 (from a live CFBD API pull this project doesn't have
credentials/network to redo here). This means build_coefficients.py's
per-team ratings work fine back to 2010, but the conference-level rollup
(which depends on team_membership_by_season) will simply have no data
for 2010-2013 -- teams without a membership row that year are silently
excluded from any conference sum for that year, not an error.

Usage:
    python src/bootstrap_league_db.py \
        --backup db/league_backup_before_playoff_migration.db \
        --out db/league.db
"""
from __future__ import annotations

import argparse
import csv
import sqlite3
from pathlib import Path

from team_identity import resolve_database_name

# Schools that played major-college football between 1869 and 1979 and have
# no row in the modern registry, which holds today's top division and
# nothing else. Nearly all of them are real programs that left that
# division rather than obscure ones -- Princeton, Yale, Harvard, Holy
# Cross, VMI -- and a rating cannot read a game whose teams it cannot
# name. The file carries the evidence each name was admitted on: the
# seasons it appears in, the games it played, and the classifications the
# provider recorded for it at the time.
HISTORICAL_PROGRAMS = Path(__file__).resolve().parent.parent / (
    "data/reference/historical_programs.csv")

# Genuinely-missing FBS teams (verified against the backup's 138 teams --
# not resolvable via alias to anything that already exists).
# Idaho: FBS through 2017, dropped to FCS in 2018 -- absent from a
#   2014+-only CFBD teams pull is plausible if that pull was scoped
#   to post-transition years, but Idaho appears as FBS in earlier data.
# Massachusetts (UMass): FBS independent, should exist regardless of year.
NEW_TEAMS = ["Idaho", "Massachusetts"]

# Dead/unused duplicate entries found in the original backup's 138 teams --
# each had ZERO games across the entire 2010-2025 dataset at time of
# discovery. UMass was (and still is) a duplicate of "Massachusetts" (the
# actual team with real games) -- genuinely dead, stays removed.
#
# North Dakota State and Sacramento State were ALSO correctly diagnosed as
# dead at the time (zero games, FCS programs with no business in an
# FBS-only table) -- but that diagnosis is now outdated: both are real,
# legitimate FBS debutants starting the 2026 season (NDSU -> Mountain
# West, Sacramento State -> MAC; confirmed via NCAA Division I Cabinet
# coverage, June-July 2026). They're kept here (not deleted) since they
# already exist as rows in the backup's 138 teams -- no need to also add
# them via NEW_TEAMS below, just stop removing them. Their 2026 games and
# membership come through normally via the already-established data load
# and membership-snapshot mechanisms once the team rows themselves aren't
# being wrongly deleted first.
DEAD_TEAMS = ["UMass"]

# alias -> canonical team_name already in the backup's teams table
NEW_ALIASES = {
    "App State": "Appalachian State",
    "Florida Atlantic": "FAU",
    "Florida International": "FIU",
    "UL Monroe": "ULM",
    "UMass": "Massachusetts",
}


def build_schema(conn: sqlite3.Connection, schema_path: Path) -> None:
    conn.executescript(schema_path.read_text())


def copy_table(src: sqlite3.Connection, dst: sqlite3.Connection, table: str, columns: str) -> int:
    rows = src.execute(f"SELECT {columns} FROM {table}").fetchall()
    if not rows:
        return 0
    placeholders = ",".join("?" for _ in columns.split(","))
    dst.executemany(f"INSERT INTO {table} ({columns}) VALUES ({placeholders})", rows)
    return len(rows)


def historical_programs(path: Path = HISTORICAL_PROGRAMS) -> list[str]:
    """The reviewed names, in file order, refusing a repeated one."""
    rows = list(csv.DictReader(path.open()))
    names = [row["team_name"].strip() for row in rows]
    if not names:
        raise ValueError(f"No historical programs in {path}")
    repeated = {name for name in names if names.count(name) > 1}
    if repeated:
        raise ValueError(f"Repeated historical program: {sorted(repeated)}")
    return names


def add_historical_programs(dst: sqlite3.Connection,
                            path: Path = HISTORICAL_PROGRAMS) -> tuple[int, int]:
    """Give each one a row, and never a second row to a school that has one.

    Resolution goes through the same reviewed path the game loader uses, so
    a name that already reaches a team by alias is skipped rather than
    duplicated, and a name that reaches two different teams raises instead
    of quietly picking one.
    """
    cur = dst.cursor()
    added = known = 0
    for name in historical_programs(path):
        if resolve_database_name(cur, name):
            known += 1
            continue
        cur.execute("INSERT INTO teams (team_name) VALUES (?)", (name,))
        added += 1
    dst.commit()
    return added, known


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--backup", default="db/league_backup_before_playoff_migration.db")
    p.add_argument("--out", default="db/league.db")
    p.add_argument("--schema", default="sql/schema.sql")
    args = p.parse_args()

    out_path = Path(args.out)
    if out_path.exists():
        raise SystemExit(f"{out_path} already exists -- delete it first if you want a clean rebuild.")

    src = sqlite3.connect(args.backup)
    dst = sqlite3.connect(str(out_path))

    build_schema(dst, Path(args.schema))

    n_teams = copy_table(src, dst, "teams", "team_id, team_name, short_name, state")
    n_aliases = copy_table(src, dst, "team_aliases", "alias, team_name")
    n_membership = copy_table(
        src, dst, "team_membership_by_season", "team_id, season_year, conference_real, is_fbs"
    )
    dst.commit()

    print(f"Copied from backup: {n_teams} teams, {n_aliases} aliases, {n_membership} membership rows")

    # Remove dead/duplicate teams before anything else touches them
    cur = dst.cursor()
    removed = 0
    for name in DEAD_TEAMS:
        row = cur.execute("SELECT team_id FROM teams WHERE team_name = ?", (name,)).fetchone()
        if not row:
            continue
        tid = row[0]
        cur.execute("DELETE FROM team_aliases WHERE team_name = ?", (name,))
        cur.execute("DELETE FROM team_membership_by_season WHERE team_id = ?", (tid,))
        cur.execute("DELETE FROM teams WHERE team_id = ?", (tid,))
        removed += 1
    dst.commit()
    print(f"Removed {removed} dead/duplicate teams: {DEAD_TEAMS}")

    # Add genuinely-missing teams
    added_teams = 0
    for name in NEW_TEAMS:
        cur.execute("SELECT 1 FROM teams WHERE team_name = ?", (name,))
        if not cur.fetchone():
            cur.execute("INSERT INTO teams (team_name) VALUES (?)", (name,))
            added_teams += 1
    dst.commit()
    print(f"Added {added_teams} missing teams: {NEW_TEAMS}")

    # Add new aliases (only if the canonical target actually exists)
    added_aliases = 0
    for alias, canonical in NEW_ALIASES.items():
        cur.execute("SELECT 1 FROM teams WHERE team_name = ?", (canonical,))
        if not cur.fetchone():
            print(f"  WARNING: alias target '{canonical}' not found in teams -- skipping alias '{alias}'")
            continue
        cur.execute("SELECT 1 FROM team_aliases WHERE alias = ?", (alias,))
        if not cur.fetchone():
            cur.execute("INSERT INTO team_aliases (alias, team_name) VALUES (?, ?)", (alias, canonical))
            added_aliases += 1
    dst.commit()
    print(f"Added {added_aliases} new aliases: {list(NEW_ALIASES.keys())}")

    added_historical, known_historical = add_historical_programs(dst)
    print(f"Added {added_historical} historical programs "
          f"({known_historical} already had a row)")

    src.close()
    dst.close()
    print(f"\nBootstrapped {out_path}")


if __name__ == "__main__":
    main()
