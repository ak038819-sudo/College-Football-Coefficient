#!/usr/bin/env python3
"""Turn the staged 1869-1979 archive into committed files the site can use.

WHY THIS EXISTS. The backfill staged 49,692 games into a database that
lives as an Actions artifact and nowhere else, so nothing in the
repository has ever seen them: every exporter reads tables built from
`data/raw/`, and `data/raw/` starts at 1980. This writes the archive out
in that same shape, one file a season, so that the rest of the pipeline
can be pointed at it in the ordinary way.

WHAT IT DECIDES, AND WHAT IT DOES NOT. Every staged game is written out,
whatever division it was played at: dropping a game here would make the
archive quieter than the source, and the source is the point. What it
does add is `rateable`, which is 1 only where BOTH sides were
major-college in THAT season on the provider's own contemporary
evidence, and both scores are present. Unknown is not yes. A rating that
reads this file therefore gets the major-college game and nothing else,
while a schedule page can still show the whole season.

Raw school names are kept exactly as the source wrote them. Resolving
them to the modern registry is a separate, reviewed step and is not done
here.

Reads only. The staging database is opened read-only; nothing is fetched.
"""
from __future__ import annotations

import argparse
import csv
import json
import sqlite3
import sys
from collections import defaultdict
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from build_historical_eligibility import (  # noqa: E402
    MAJOR_COLLEGE, build as build_eligibility)

FIRST, LAST = 1869, 1979

FIELDS = [
    "source", "source_game_id", "season", "season_type", "week", "date",
    "home_name_raw", "away_name_raw", "home_score", "away_score",
    "neutral_site", "venue", "home_conference", "away_conference",
    "home_classification", "away_classification",
    "home_eligibility", "away_eligibility", "rateable", "payload_sha256",
]

ELIGIBILITY_FIELDS = [
    "season", "team_raw", "eligibility", "games", "games_classified",
    "game_classifications", "record_classification", "has_record_line",
]


def read_only(path: Path) -> sqlite3.Connection:
    return sqlite3.connect(f"file:{path}?mode=ro", uri=True)


def payload_week(payload_json: str):
    """The week the source recorded, or '' where it recorded none.

    The staging table has no week column -- it stores the whole payload
    instead -- and the production game row has one, so it is read back out
    of the payload rather than counted up from the dates, which would
    invent a schedule the source never claimed.
    """
    try:
        payload = json.loads(payload_json or "")
    except (TypeError, ValueError):
        return ""
    if not isinstance(payload, dict):
        return ""
    for key in ("week", "Week"):
        value = payload.get(key)
        if value is not None and str(value).strip() != "":
            return value
    return ""


def eligibility_index(rows):
    return {(int(row["season"]), row["team_raw"]): row["eligibility"]
            for row in rows}


def game_rows(archive, eligibility, first, last):
    """Every staged game in the range, oldest season first."""
    index = eligibility_index(eligibility)
    cursor = archive.execute(
        """SELECT source, source_game_id, season, season_type, start_date,
                  home_name_raw, away_name_raw, home_score, away_score,
                  neutral_site, venue, home_conference, away_conference,
                  home_classification, away_classification,
                  source_payload_json, payload_sha256
           FROM archive_games WHERE season BETWEEN ? AND ?
           ORDER BY season, start_date, source_game_id""", (first, last))
    for row in cursor:
        (source, game_id, season, season_type, start_date, home, away,
         home_score, away_score, neutral, venue, home_conf, away_conf,
         home_class, away_class, payload, sha) = row
        season = int(season)
        home_call = index.get((season, home or ""), "unknown")
        away_call = index.get((season, away or ""), "unknown")
        rateable = int(
            home_call == MAJOR_COLLEGE and away_call == MAJOR_COLLEGE
            and home_score is not None and away_score is not None)
        yield season, {
            "source": source,
            "source_game_id": game_id,
            "season": season,
            "season_type": season_type or "",
            "week": payload_week(payload),
            "date": (start_date or "")[:10],
            "home_name_raw": home or "",
            "away_name_raw": away or "",
            "home_score": "" if home_score is None else home_score,
            "away_score": "" if away_score is None else away_score,
            "neutral_site": "" if neutral is None else int(neutral),
            "venue": venue or "",
            "home_conference": home_conf or "",
            "away_conference": away_conf or "",
            "home_classification": home_class or "",
            "away_classification": away_class or "",
            "home_eligibility": home_call,
            "away_eligibility": away_call,
            "rateable": rateable,
            "payload_sha256": sha,
        }


def write(out_dir: Path, archive, records, first=FIRST, last=LAST):
    """Write each season's games and the eligibility they were cut by.

    ONE FILE A SEASON ON BOTH SIDES. A run can be asked for part of the
    range, and a single shared eligibility table would then be rewritten
    with that part alone while every other season's games stayed on disk
    -- leaving games whose evidence had been deleted. Per season, a
    partial run rewrites only the seasons it was asked for.
    """
    if first < FIRST or last > LAST or last < first:
        raise ValueError("Historical range must be within 1869-1979")
    out_dir.mkdir(parents=True, exist_ok=True)
    eligibility = build_eligibility(archive, records, first, last)
    by_season = defaultdict(list)
    for season, row in game_rows(archive, eligibility, first, last):
        by_season[season].append(row)
    eligibility_by_season = defaultdict(list)
    for row in eligibility:
        eligibility_by_season[int(row["season"])].append(row)

    for season, rows in sorted(by_season.items()):
        _table(out_dir / f"games_{season}.csv", FIELDS, rows)
        _table(out_dir / f"eligibility_{season}.csv", ELIGIBILITY_FIELDS,
               eligibility_by_season.get(season, []))

    return summarize(by_season, eligibility, first, last)


def _table(path: Path, fields, rows):
    with path.open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)


def summarize(by_season, eligibility, first, last):
    seasons = {}
    names = set()
    for season, rows in by_season.items():
        rated = [row for row in rows if row["rateable"]]
        seasons[season] = {"games": len(rows), "rateable": len(rated)}
        for row in rated:
            names.add(row["home_name_raw"])
            names.add(row["away_name_raw"])
    return {
        "years": [first, last],
        "seasons_written": len(by_season),
        "games": sum(entry["games"] for entry in seasons.values()),
        "rateable_games": sum(entry["rateable"] for entry in seasons.values()),
        "rateable_schools": sorted(names),
        "team_seasons": len(eligibility),
        "by_season": {str(season): seasons[season]
                      for season in sorted(seasons)},
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--staging", type=Path, required=True)
    parser.add_argument("--records", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--start", type=int, default=FIRST)
    parser.add_argument("--end", type=int, default=LAST)
    args = parser.parse_args()

    for path in (args.staging, args.records):
        if path.resolve().name == "league.db":
            parser.error("Refusing production database")
    if not args.staging.exists():
        parser.error(f"No staged archive at {args.staging}")

    archive = read_only(args.staging)
    if args.records.exists():
        records = read_only(args.records)
    else:
        print("No records database: game rows are the only evidence.")
        records = sqlite3.connect(":memory:")
    summary = write(args.out, archive, records, args.start, args.end)
    printable = dict(summary)
    printable["rateable_schools"] = len(summary["rateable_schools"])
    print(json.dumps(printable, indent=2, sort_keys=True))
    print(f"--- {len(summary['rateable_schools'])} schools appear in a "
          "rateable game ---")
    for name in summary["rateable_schools"]:
        print(f"SCHOOL\t{name}")
    print("--- end ---")


if __name__ == "__main__":
    main()
