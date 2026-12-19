#!/usr/bin/env python3
"""Build isolated descriptive scouting JS assets from archived, verified CFBD inputs.

Never changes the supplied production league DB: SQLite backup is taken into
memory before loading research splits. Every asset is versioned by its content.
"""
from __future__ import annotations
import argparse
import csv
import hashlib
import json
import sqlite3
from datetime import date, timedelta
from pathlib import Path
try:
    from src.load_game_advanced import load_game_advanced
    from src.export_matchup_descriptive import build_descriptive_contract
    from src.validate_matchup_descriptive_contract import verify_contract
    from src.check_matchup_data_readiness import readiness_report
except ModuleNotFoundError:
    from load_game_advanced import load_game_advanced
    from export_matchup_descriptive import build_descriptive_contract
    from validate_matchup_descriptive_contract import verify_contract
    from check_matchup_data_readiness import readiness_report

SOURCE_ROOT = Path("data/research/matchup_cfbd")

# The two seasons that have a VERIFIED archived snapshot under SOURCE_ROOT.
# These fail closed: a missing or invalid snapshot stops the build, because
# the live site's scouting panel has been built from them since the layer
# shipped and silently losing one would be worse than not deploying.
ARCHIVED_SEASONS = (2025, 2026)

# Older seasons come from `data/raw/game_advanced_<year>.csv`, which carried
# no play-type splits until the 2026-12-16 backfill re-fetched 2001-2025.
# They are OPTIONAL: a season that cannot meet the coverage bar is skipped
# with a printed reason rather than failing a deploy.
#
# 2008 and not 2001, MEASURED over every season's paired-game fraction (the
# share of eligible FBS matchups where BOTH sides carry the metric):
#
#     2001 61.7%   2004 66.7%   2007 90.2%   2010 97.6%   2013 100%
#     2002  4.4%   2005 84.8%   2008 96.7%   2011 98.9%   2014-2019 97.9-99.9%
#     2003 66.1%   2006 87.5%   2009 97.9%   2012 98.6%   2020-2026 99.5-100%
#
# The provider's own coverage falls off a cliff before 2008, and a scouting
# percentile built on two thirds of a season's matchups is not a percentile
# of that season. Everything from 2008 sits at 96.7% or better.
FIRST_WIDE_SEASON = 2008

# The share of a season's eligible matchups that must carry a metric on BOTH
# sides. 0.95 rather than the 1.0 the archived seasons are held to: the
# measurement above shows the qualifying seasons run 96.7% upward, so this
# admits them all while refusing anything that drifts materially below what
# was measured. A season's real figure is recorded in its own asset.
MIN_WIDE_PAIRED_FRACTION = 0.95

SPLIT_COLUMNS = {
    "off_rush_success_rate", "off_rush_ppa", "off_rush_explosiveness",
    "off_pass_success_rate", "off_pass_ppa", "off_pass_explosiveness",
}

def has_split_observations(path: Path) -> bool:
    if not path.is_file() or not path.stat().st_size:
        return False
    with path.open(newline="", encoding="utf-8") as fh:
        reader = csv.DictReader(fh)
        if not SPLIT_COLUMNS.issubset(set(reader.fieldnames or ())):
            return False
        return any(all(str(row.get(k) or "").strip() for k in SPLIT_COLUMNS) for row in reader)

def latest_covered_game(conn: sqlite3.Connection, season: int) -> str | None:
    query = ("SELECT MAX(SUBSTR(g.game_date,1,10)) FROM games g "
             "JOIN game_team_advanced a ON a.game_id=g.game_id "
             "JOIN team_membership_by_season mh ON mh.team_id=g.home_team_id AND mh.season_year=g.season_year "
             "JOIN team_membership_by_season ma ON ma.team_id=g.away_team_id AND ma.season_year=g.season_year "
             "WHERE g.season_year=? AND mh.is_fbs=1 AND ma.is_fbs=1 "
             "AND g.home_score IS NOT NULL AND g.away_score IS NOT NULL "
             "AND a.off_rush_success_rate IS NOT NULL")
    return conn.execute(query, (season,)).fetchone()[0]


def wide_seasons(latest: int) -> tuple:
    """The optional seasons to try, newest archived season aside.

    A season is only attempted when `data/raw` actually holds split
    observations for it, so a checkout taken before the 2026-12-16 backfill
    exports exactly what it did before.
    """
    return tuple(
        year for year in range(FIRST_WIDE_SEASON, latest + 1)
        if year not in ARCHIVED_SEASONS
        and has_split_observations(Path(f"data/raw/game_advanced_{year}.csv")))


def paired_fraction(conn: sqlite3.Connection, season: int) -> float:
    """The share of the season's eligible FBS matchups carrying BOTH sides.

    Read off the same readiness report the gate uses, so the number recorded
    in the asset is the number the gate judged and not a second measurement
    that could disagree with it.
    """
    report = readiness_report(conn, (season,), min_paired_fraction=MIN_WIDE_PAIRED_FRACTION,
                              min_team_fraction=MIN_WIDE_PAIRED_FRACTION)
    seasons = report.get("seasons") or {}
    entry = seasons.get(str(season)) or seasons.get(season) or {}
    metrics = entry.get("metrics") or {}
    fractions = [m["paired_games"] / m["eligible_games"]
                 for m in metrics.values()
                 if m.get("eligible_games")]
    # The WEAKEST metric, not the average: a percentile table is only as
    # covered as the thinnest row a reader can look at.
    return min(fractions) if fractions else 0.0


def prune_unproduced_assets(out: Path, versions: dict) -> list:
    """Delete season assets this export run did not produce, and name them.

    A season that fails the coverage gate must not stay SELECTABLE. These
    assets are COMMITTED, and `build_dashboard.py` builds the page's
    `SCOUTING_VERSIONS` by globbing this directory rather than reading the
    dict `export` returns, so a refused season whose file was left behind
    keeps its entry in the season picker and goes on serving exactly the data
    the gate just turned down.
    """
    removed = []
    for stale in sorted(out.glob("*.js")):
        if stale.stem not in versions:
            print(f"{stale.stem}: removed, not produced by this export")
            stale.unlink()
            removed.append(stale.stem)
    return removed


def export(db_path: str, output: str = "ui/data/scouting", as_of: str | None = None) -> dict:
    paths = [SOURCE_ROOT / f"game_advanced_{year}.csv" for year in ARCHIVED_SEASONS]
    if not all(p.is_file() and p.stat().st_size for p in paths):
        raise FileNotFoundError("Verified CFBD research snapshots missing; fail closed")
    out = Path(output)
    out.mkdir(parents=True, exist_ok=True)
    # Read-only original; all mutable research data stays in the scratch database.
    source = sqlite3.connect(f"file:{Path(db_path).resolve().as_posix()}?mode=ro", uri=True)
    scratch = sqlite3.connect(":memory:")
    try:
        source.backup(scratch)
        input_sources = {}
        coverage = {}
        for year, archive in zip(ARCHIVED_SEASONS, paths):
            fresh = Path(f"data/raw/game_advanced_{year}.csv")
            candidates = [fresh, archive] if has_split_observations(fresh) else [archive]
            used = False
            for path in candidates:
                result = load_game_advanced(scratch, str(path))
                if result["unmatched"] or result["loaded"] <= 0:
                    if path == archive:
                        raise ValueError(f"Invalid archived CFBD research data: {path}: {result}")
                    continue
                if path == fresh:
                    evidence = readiness_report(
                        scratch, (year,), min_paired_fraction=1.0, min_team_fraction=1.0)
                    if not evidence["coverage_gate_passed"]:
                        continue
                if not latest_covered_game(scratch, year):
                    continue
                input_sources[str(year)] = str(path)
                coverage[str(year)] = 1.0
                used = True
                break
            if not used:
                raise ValueError(f"No usable advanced source for {year}")

        # The optional older seasons. Everything here SKIPS rather than
        # raises: one patchy season must not take a deploy down with it.
        for year in wide_seasons(max(ARCHIVED_SEASONS)):
            path = Path(f"data/raw/game_advanced_{year}.csv")
            result = load_game_advanced(scratch, str(path))
            if result["unmatched"] or result["loaded"] <= 0:
                print(f"{year}: skipped, advanced source did not load ({result})")
                continue
            measured = paired_fraction(scratch, year)
            if measured < MIN_WIDE_PAIRED_FRACTION:
                print(f"{year}: skipped, {measured:.1%} of eligible matchups carry both "
                      f"sides (needs {MIN_WIDE_PAIRED_FRACTION:.0%})")
                continue
            if not latest_covered_game(scratch, year):
                print(f"{year}: skipped, no completed source-covered FBS game")
                continue
            input_sources[str(year)] = str(path)
            coverage[str(year)] = measured

        versions = {}
        for year in sorted(int(y) for y in input_sources):
            # Source is season-scoped; never label a future game as observed.
            captured = latest_covered_game(scratch, year)
            if not captured:
                raise ValueError(f"{year}: no completed source-covered FBS games")
            # Strict earlier-date filtering: cutoff is the day AFTER the last
            # source-covered completed matchup. Never imply future coverage.
            source_cutoff = (date.fromisoformat(captured) + timedelta(days=1)).isoformat()
            if as_of and year == max(ARCHIVED_SEASONS):
                requested = date.fromisoformat(as_of)
                if requested > date.fromisoformat(source_cutoff):
                    raise ValueError("Requested scouting cutoff exceeds archived coverage")
                cutoff = as_of
            else:
                cutoff = source_cutoff
            data = build_descriptive_contract(scratch, season=year, as_of=cutoff)
            data['advanced_source_path'] = input_sources[str(year)]
            # What share of the season's matchups this rests on. Carried so a
            # reader of a 2008 panel is not told the same thing as a reader of
            # a 2025 one when the two are not equally covered.
            data['paired_fraction'] = round(coverage[str(year)], 4)
            validation = verify_contract(data)
            if not validation["passed"] or validation["rated_team_metric_pairs"] < 1:
                if year in ARCHIVED_SEASONS:
                    raise ValueError(f"{year}: scouting contract failed: {validation}")
                print(f"{year}: skipped, scouting contract failed: {validation}")
                continue
            # No fabricated values and no script injection; json.dumps is safe
            # for JS literals because the payload is JSON built from numeric IDs.
            raw = json.dumps(data, separators=(",", ":"), allow_nan=False)
            text = f'window.__ELOCAST_SCOUTING__ = window.__ELOCAST_SCOUTING__ || {{}};\nwindow.__ELOCAST_SCOUTING__[{year}] = {raw};\n'
            path = out / f"{year}.js"
            path.write_text(text, encoding="utf-8")
            versions[str(year)] = hashlib.sha256(text.encode()).hexdigest()[:12]
        prune_unproduced_assets(out, versions)
        return versions
    finally:
        scratch.close()
        source.close()


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--db", default="db/league.db")
    p.add_argument("--out", default="ui/data/scouting")
    p.add_argument("--as-of", default=None)
    a=p.parse_args()
    print(json.dumps(export(a.db,a.out,a.as_of), sort_keys=True))

if __name__ == "__main__":
    main()
