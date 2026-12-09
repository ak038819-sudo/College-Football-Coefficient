#!/usr/bin/env python3
"""What a college-basketball play archive would cost, measured twice over.

Both numbers in this projection are MEASURED and neither is guessed: the
bytes a game costs come from a real collection run, and the games a season
holds come from THIS ARCHIVE, season by season.

WHY THE SECOND ONE IS READ FROM THE ARCHIVE. The first version of this script
used 654 games a season, the number ESPN's own season event list returns for
men's college basketball. That endpoint is not a census of the league: our
archive holds about 6,000 games for the same season, so the projection came
out nearly ten times too small and reversed its own conclusion about whether
the archive fits. Found by Codex on PR #275. The games this layer would
collect are the games WE have, so they are counted here.

The ceiling is real. GitHub Pages publishes this repository and the published
payload is already 461 MB of a 1 GB cap, with `.git` 429 MB of that
(docs/published-payload.md), so whether an archive fits is a decision to take
before a backfill rather than after.
"""
from __future__ import annotations

import argparse
import json
import sqlite3
import sys
from pathlib import Path

# Measured by scripts/probe_espn_feeds.py on 2026-12-06: the first season
# whose sampled games all carried play-by-play.
FIRST_SEASON_WITH_PLAYS = 2006
# What Pages has left, measured 2026-11-01 (docs/published-payload.md).
PAYLOAD_BYTES = 461_000_000
PAGES_CAP_BYTES = 1_000_000_000
DEFAULT_DB = Path('db/ncaambb.db')


def season_counts(database):
    """{season: (games in the schedule, games final)} from the archive."""
    connection = sqlite3.connect(f'file:{database}?mode=ro', uri=True)
    try:
        rows = connection.execute(
            'SELECT season, COUNT(*) AS games,'
            " SUM(CASE WHEN status = 'final' THEN 1 ELSE 0 END) AS final"
            ' FROM game GROUP BY season ORDER BY season').fetchall()
    finally:
        connection.close()
    return {row[0]: (row[1], row[2] or 0) for row in rows}


def bytes_a_game(report):
    """The stored cost of a game, over the games the files actually hold."""
    on_disk = sum(file['bytes'] for file in report['files'])
    games = sum(file['games'] for file in report['files'])
    if not games:
        return None, 0, 0
    return on_disk / games, games, on_disk


def summarize(report, counts):
    """What the seasons we hold would cost, and what reaching 2006 would add.

    A season whose games are not nearly all final is projected on its
    SCHEDULE rather than on the games finished so far: 1,831 of 6,072 games
    played today says nothing about what the season costs in April. That also
    covers 2020-21, which lost a tenth of its schedule to cancellations.
    """
    per_game, measured_games, on_disk = bytes_a_game(report)
    if per_game is None:
        return None
    # A cost a game is only comparable to another one under the same rule
    # about which plays are stored, so the projection carries it.
    keep = report.get('keep', 'measured')
    seasons = {}
    for season, (scheduled, final) in sorted(counts.items()):
        games = scheduled if final < scheduled * 0.9 else final
        seasons[season] = {'games': games, 'bytes': games * per_game,
                           'used_schedule': final < scheduled * 0.9}
    held_bytes = sum(row['bytes'] for row in seasons.values())
    earliest = min(seasons) if seasons else FIRST_SEASON_WITH_PLAYS
    mean_season = (held_bytes / len(seasons)) if seasons else 0
    older = max(0, earliest - FIRST_SEASON_WITH_PLAYS)
    headroom = PAGES_CAP_BYTES - PAYLOAD_BYTES
    return {
        'keep': keep,
        'plays_dropped_share': (
            report['counts'].get('plays_dropped', 0)
            / max(report['counts'].get('plays_in_feed', 0), 1)),
        'bytes_a_game': per_game,
        'measured_over_games': measured_games,
        'measured_bytes': on_disk,
        'plays_a_game': (report['counts']['plays'] / report['games_stored']
                         if report['games_stored'] else None),
        'seasons': seasons,
        'held_seasons': len(seasons),
        'held_bytes': held_bytes,
        'earliest_season_held': earliest,
        'older_seasons_to_2006': older,
        'older_bytes': older * mean_season,
        'everything_bytes': held_bytes + older * mean_season,
        'headroom_bytes': headroom,
        'held_fits': held_bytes < headroom,
        'everything_fits': held_bytes + older * mean_season < headroom,
    }


def render(sizing):
    if sizing is None:
        return '\nNo games were stored, so nothing can be projected.\n'
    lines = [
        '',
        '### What the archive would cost to carry',
        '',
        f"Measured over {sizing['measured_over_games']} games: "
        f"{sizing['bytes_a_game'] / 1024:.1f} KB a game gzipped"
        + (f", {sizing['plays_a_game']:.0f} plays a game."
           if sizing['plays_a_game'] else '.'),
        '',
        ('Storing only the plays a measure reads, which dropped '
         f"{100 * sizing['plays_dropped_share']:.0f}% of what the feed "
         'carried.' if sizing['keep'] != 'everything'
         else 'Storing every play the feed carried.'),
        '',
        '| season | games | stored |',
        '| --- | --- | --- |',
    ]
    for season, row in sorted(sizing['seasons'].items()):
        note = (' (its schedule: not all of it was played)'
                if row['used_schedule'] else '')
        lines.append(f"| {season} | {row['games']}{note} | "
                     f"{row['bytes'] / 1e6:.0f} MB |")
    lines += [
        '',
        f"The {sizing['held_seasons']} seasons this archive holds would cost "
        f"**{sizing['held_bytes'] / 1e6:.0f} MB**, against "
        f"{sizing['headroom_bytes'] / 1e6:.0f} MB of headroom under the 1 GB "
        'Pages cap.',
        '',
    ]
    if sizing['older_seasons_to_2006']:
        lines += [
            f"Reaching back to {FIRST_SEASON_WITH_PLAYS}, where ESPN's "
            f"play-by-play starts, would add about "
            f"{sizing['older_seasons_to_2006']} more seasons at this season "
            f"size -- roughly {sizing['older_bytes'] / 1e6:.0f} MB more, for "
            f"**{sizing['everything_bytes'] / 1e6:.0f} MB** in all. Those "
            'seasons are not in this archive, so their game counts are an '
            'estimate from the seasons that are.',
            '',
        ]
    verdict = []
    if not sizing['held_fits']:
        verdict.append('**Even the seasons we already hold DO NOT FIT** in '
                       'the repository.')
    elif not sizing['everything_fits']:
        verdict.append('The seasons we hold fit, but **the full '
                       f'{FIRST_SEASON_WITH_PLAYS}-onward archive does '
                       'NOT**.')
    else:
        verdict.append('The whole archive fits.')
    if not sizing['everything_fits']:
        verdict.append(
            'Narrowing to the plays a measure reads is already applied, so '
            'what is left to give is seasons, or an archive outside the '
            'published repository.'
            if sizing['keep'] != 'everything' else
            'Storing only the plays a measure reads is the first thing to '
            'try: measure it with `--keep measured`.')
    lines += [' '.join(verdict), '']
    return '\n'.join(lines)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--report', required=True)
    parser.add_argument('--database', default=str(DEFAULT_DB))
    args = parser.parse_args(argv)
    path = Path(args.report)
    if not path.exists():
        print(f'No report at {path}; nothing to size.')
        return 0
    database = Path(args.database)
    if not database.exists():
        print(f'No archive at {database}, so the games a season holds cannot '
              'be counted and nothing is projected.')
        return 0
    report = json.loads(path.read_text())
    sys.stdout.write(render(summarize(report, season_counts(database))))
    return 0


if __name__ == '__main__':
    sys.exit(main())
