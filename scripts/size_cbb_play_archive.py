#!/usr/bin/env python3
"""What a full college-basketball play archive would cost, from a real slice.

Projected from what a collection run actually stored, never from one game:
the per-game size varies with how long the game was and whether it went to
overtime, so the arithmetic below multiplies a MEASURED mean by a MEASURED
number of games a season.

The ceiling this is measured against is real. GitHub Pages publishes this
repository and the published payload is already 461 MB of a 1 GB cap, with
`.git` 429 MB of that, so an archive that cannot fit is a decision to take
before a backfill, not after.
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

# Measured by scripts/probe_espn_feeds.py on 2026-12-06: ESPN's season event
# list for men's college basketball, and the first season whose games all
# carry play-by-play.
GAMES_A_SEASON = 654
FIRST_SEASON_WITH_PLAYS = 2006
THROUGH_SEASON = 2027
# What Pages has left, measured 2026-11-01 (docs/published-payload.md).
PAYLOAD_BYTES = 461_000_000
PAGES_CAP_BYTES = 1_000_000_000


def summarize(report, *, games_a_season=GAMES_A_SEASON):
    stored = report['games_stored']
    if not stored:
        return None
    on_disk = sum(file['bytes'] for file in report['files'])
    # Bytes per game as stored, measured over the games this run collected.
    # The files hold games from earlier runs too, so the divisor is the games
    # in the files, not the games this run fetched.
    games_in_files = sum(file['games'] for file in report['files']) or stored
    per_game = on_disk / games_in_files
    seasons = THROUGH_SEASON - FIRST_SEASON_WITH_PLAYS + 1
    archive = per_game * games_a_season * seasons
    return {
        'games_in_files': games_in_files,
        'bytes_on_disk': on_disk,
        'bytes_a_game': per_game,
        'plays_a_game': report['counts']['plays'] / stored,
        'seasons': seasons,
        'season_bytes': per_game * games_a_season,
        'archive_bytes': archive,
        'headroom_bytes': PAGES_CAP_BYTES - PAYLOAD_BYTES,
        'fits': archive < (PAGES_CAP_BYTES - PAYLOAD_BYTES),
    }


def render(sizing):
    if sizing is None:
        return '\nNo games were stored, so nothing can be projected.\n'
    lines = [
        '',
        '### What the whole archive would cost',
        '',
        f"Measured over {sizing['games_in_files']} games: "
        f"{sizing['bytes_a_game'] / 1024:.1f} KB a game gzipped, "
        f"{sizing['plays_a_game']:.0f} plays a game.",
        '',
        f"A season of {GAMES_A_SEASON} games is about "
        f"{sizing['season_bytes'] / 1e6:.0f} MB, and "
        f"{FIRST_SEASON_WITH_PLAYS}-{THROUGH_SEASON} "
        f"({sizing['seasons']} seasons) about "
        f"**{sizing['archive_bytes'] / 1e9:.2f} GB**.",
        '',
        f"Pages has roughly {sizing['headroom_bytes'] / 1e6:.0f} MB of "
        'headroom under the 1 GB cap, so the whole archive '
        + ('FITS, with room to spare.' if sizing['fits']
           else '**DOES NOT FIT** in the repository. Either fewer seasons '
                'are carried, or only the play kinds a measure reads are '
                'kept, or the archive lives outside git.'),
        '',
    ]
    return '\n'.join(lines)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--report', required=True)
    parser.add_argument('--games-a-season', type=int, default=GAMES_A_SEASON)
    args = parser.parse_args(argv)
    path = Path(args.report)
    if not path.exists():
        print(f'No report at {path}; nothing to size.')
        return 0
    report = json.loads(path.read_text())
    sys.stdout.write(render(summarize(report,
                                      games_a_season=args.games_a_season)))
    return 0


if __name__ == '__main__':
    sys.exit(main())
