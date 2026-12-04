"""The historical NBA games, extracted once and committed.

The audit established what the Kaggle dataset holds (see
`docs/nba-historical-ingestion.md`): team game results from 1946-47, and no
player statistics of any kind. This module takes the one part that is
usable and reduces 4.66 GB to a file small enough to live in the
repository.

WHY COMMIT THE EXTRACT RATHER THAN READ THE DATASET EACH TIME. The refresh
runs on every push and would otherwise need the Kaggle credential and a
4.66 GB download to rebuild ratings for seasons that have not changed since
1957. Committing the extract makes the historical half of the archive an
INPUT, like every other input this project builds a database from: no key,
no network, reproducible from a checkout, and diffable when the upstream
dataset moves.

THE BOUNDARY IS 2002, AND IT IS A REFUSAL, NOT A FILTER. Our own feed owns
2001-02 onward; this extract stops at 2000-01. A row at or after the
boundary is an error that stops the extract, because the one thing this
must never do is offer a second opinion about a season we already measure.

WHAT IS DELIBERATELY NOT HERE. The extract carries the provider's own team
ids and names and does not resolve them to our franchises. Resolution is
`src/nba/historical_identity.py`, and keeping it separate means the
committed file is a record of what the source said, which a later
correction to our crosswalk cannot silently rewrite.
"""

from __future__ import annotations

import csv
import gzip
import io
import json
import sqlite3
import sys
from datetime import datetime, timezone
from pathlib import Path

from src.nba.historical_audit import (SEASON_ID_PREFIX, classify_season_type,
                                      connect_readonly, normalize_season)

# The first season our own feed carries. See `identity.FIRST_SEASON`; it is
# repeated as a literal here on purpose, so that this module's boundary is
# visible in this file and a change to one is not silently a change to both.
OUR_FIRST_SEASON = 2002

DEFAULT_SOURCE = Path('data/raw/nba/kaggle/nba.sqlite')
DEFAULT_OUT = Path('data/nba/historical')
GAMES_FILE = 'games-1947-2001.csv.gz'
TEAMS_FILE = 'teams.csv'
PROVENANCE_FILE = 'source.json'

# The phases a rating may be replayed from. The pre-season and the All-Star
# game are extracted as neither: they are dropped here rather than carried
# and filtered later, because a file that holds them invites a later reader
# to average them in.
KEPT_PHASES = ('regular', 'postseason', 'play-in')

COLUMNS = ('season', 'season_label', 'season_type', 'game_date',
           'provider_game_id', 'home_provider_team_id', 'home_team_name',
           'away_provider_team_id', 'away_team_name', 'home_points',
           'away_points')


class ExtractError(RuntimeError):
    """The dataset does not hold what the extract needs."""


def season_of(season_id, season_type) -> tuple[int | None, str]:
    """The ending year and the phase of one game row."""
    year, _, hint = normalize_season(season_id)
    return year, classify_season_type(season_type, hint)


def read_games(connection, *, boundary: int = OUR_FIRST_SEASON):
    """Every historical game, oldest first, as rows ready to write.

    Ordered by date and then by the provider's game id so that two runs of
    the same dataset version produce the same bytes and a diff means the
    upstream data moved.
    """
    counts = {'rows': 0, 'kept': 0, 'unreadable_season': 0,
              'dropped_phase': 0, 'at_or_after_boundary': 0,
              'missing_score': 0, 'missing_team': 0}
    rows = []
    for row in connection.execute(
            'SELECT season_id, season_type, game_date, game_id,'
            ' team_id_home, team_name_home, team_id_away, team_name_away,'
            ' pts_home, pts_away FROM game'):
        counts['rows'] += 1
        year, phase = season_of(row['season_id'], row['season_type'])
        if year is None:
            counts['unreadable_season'] += 1
            continue
        if year >= boundary:
            counts['at_or_after_boundary'] += 1
            continue
        if phase not in KEPT_PHASES:
            counts['dropped_phase'] += 1
            continue
        if row['team_id_home'] is None or row['team_id_away'] is None:
            counts['missing_team'] += 1
            continue
        # A score is never defaulted to zero, here least of all: a game
        # without one cannot move a rating and must not pretend it can.
        if row['pts_home'] is None or row['pts_away'] is None:
            counts['missing_score'] += 1
            continue
        date = str(row['game_date'])[:10]
        rows.append({
            'season': year,
            'season_label': f'{year - 1}-{str(year)[-2:]}',
            'season_type': phase,
            'game_date': date,
            'provider_game_id': str(row['game_id']),
            'home_provider_team_id': int(row['team_id_home']),
            'home_team_name': row['team_name_home'] or '',
            'away_provider_team_id': int(row['team_id_away']),
            'away_team_name': row['team_name_away'] or '',
            'home_points': int(row['pts_home']),
            'away_points': int(row['pts_away']),
        })
        counts['kept'] += 1
    rows.sort(key=lambda game: (game['game_date'], game['provider_game_id']))
    return rows, counts


def check(rows: list[dict], counts: dict, *,
          boundary: int = OUR_FIRST_SEASON) -> list[str]:
    """Refuse an extract that would be wrong to commit.

    These are the conditions under which the file must not be written at
    all, as opposed to the ones the provenance record merely reports.
    """
    problems = []
    if not rows:
        problems.append('the extract is empty')
        return problems
    seasons = {row['season'] for row in rows}
    if max(seasons) >= boundary:
        problems.append(
            f'a game at or after the {boundary} boundary reached the '
            'extract, which would offer a second opinion about a season we '
            'already measure')
    identifiers = [row['provider_game_id'] for row in rows]
    if len(set(identifiers)) != len(identifiers):
        problems.append(
            f'{len(identifiers) - len(set(identifiers))} duplicate provider '
            'game ids')
    level = [row for row in rows
             if row['home_points'] == row['away_points']]
    if level:
        # See `elo.outcome`: an NBA game cannot be drawn, so a level final
        # score is a fault in the data and the replay would learn from it.
        problems.append(
            f'{len(level)} games have a level final score, which an NBA '
            f'game cannot have (first: {level[0]["provider_game_id"]} on '
            f'{level[0]["game_date"]})')
    undated = [row for row in rows if len(row['game_date']) != 10]
    if undated:
        problems.append(f'{len(undated)} games have no usable date')
    return problems


def team_rows(rows: list[dict]) -> list[dict]:
    """Every provider team in the extract, with what it is called and when.

    This is the input to the crosswalk, and the span is what makes a
    defunct franchise recognisable: the Chicago Stags appear for three
    seasons and stop.
    """
    teams: dict[int, dict] = {}
    for row in rows:
        for side in ('home', 'away'):
            identifier = row[f'{side}_provider_team_id']
            name = row[f'{side}_team_name']
            found = teams.setdefault(identifier, {
                'provider_team_id': identifier, 'names': set(),
                'first_season': row['season'], 'last_season': row['season'],
                'games': 0})
            if name:
                found['names'].add(name)
            found['first_season'] = min(found['first_season'], row['season'])
            found['last_season'] = max(found['last_season'], row['season'])
            found['games'] += 1
    return [{'provider_team_id': found['provider_team_id'],
             'names': ' | '.join(sorted(found['names'])),
             'first_season': found['first_season'],
             'last_season': found['last_season'],
             'games': found['games']}
            for found in sorted(teams.values(),
                                key=lambda f: f['provider_team_id'])]


def write_extract(out_dir: Path, rows: list[dict], counts: dict, *,
                  manifest: dict | None = None) -> dict:
    """The games, the teams in them, and where they came from."""
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)

    # gzip with mtime=0: the same data must produce the same bytes, or
    # every extract looks like a change to the data.
    games_path = out / GAMES_FILE
    buffer = io.StringIO()
    writer = csv.DictWriter(buffer, fieldnames=list(COLUMNS),
                            lineterminator='\n')
    writer.writeheader()
    writer.writerows(rows)
    with gzip.GzipFile(games_path, 'wb', mtime=0) as handle:
        handle.write(buffer.getvalue().encode('utf-8'))

    teams = team_rows(rows)
    with open(out / TEAMS_FILE, 'w', newline='') as handle:
        writer = csv.DictWriter(
            handle, fieldnames=['provider_team_id', 'names', 'first_season',
                                'last_season', 'games'],
            lineterminator='\n')
        writer.writeheader()
        writer.writerows(teams)

    seasons = sorted({row['season'] for row in rows})
    provenance = {
        'extracted_at': datetime.now(timezone.utc).isoformat(
            timespec='seconds'),
        'source': 'kaggle',
        'dataset': (manifest or {}).get('dataset', 'wyattowalsh/basketball'),
        'dataset_url': (manifest or {}).get(
            'dataset_url', 'https://www.kaggle.com/datasets/'
                           'wyattowalsh/basketball'),
        'dataset_version': ((manifest or {}).get('provenance') or {}).get(
            'version'),
        'license': ((manifest or {}).get('provenance') or {}).get('license'),
        'attribution': (
            'NBA Database by Wyatt Walsh, from Kaggle, under CC BY-SA 4.0. '
            'The compilation is licensed; the underlying game results are '
            'collected from the NBA. Credit must appear wherever anything '
            'derived from this file is published.'),
        'boundary': OUR_FIRST_SEASON,
        'boundary_note': (
            f'Our own feed owns {OUR_FIRST_SEASON} onward. Nothing from this '
            'file may describe a season at or after it.'),
        'games': len(rows),
        'seasons': [seasons[0], seasons[-1]],
        'season_count': len(seasons),
        'teams': len(teams),
        'by_season_type': {phase: sum(1 for row in rows
                                      if row['season_type'] == phase)
                           for phase in KEPT_PHASES},
        'rows_read': counts['rows'],
        'rows_not_kept': {key: value for key, value in counts.items()
                          if key not in ('rows', 'kept') and value},
    }
    (out / PROVENANCE_FILE).write_text(
        json.dumps(provenance, indent=2, sort_keys=True) + '\n')
    return provenance


def read_extract(path: Path) -> list[dict]:
    """The committed extract, read back with its numbers as numbers."""
    path = Path(path)
    opener = gzip.open if path.suffix == '.gz' else open
    with opener(path, 'rt', encoding='utf-8', newline='') as handle:
        rows = list(csv.DictReader(handle))
    for row in rows:
        for column in ('season', 'home_provider_team_id', 'home_points',
                       'away_provider_team_id', 'away_points'):
            row[column] = int(row[column])
    return rows


def main(argv: list[str] | None = None) -> int:
    import argparse

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source', default=str(DEFAULT_SOURCE),
                        help="The dataset's SQLite file.")
    parser.add_argument('--out', default=str(DEFAULT_OUT))
    parser.add_argument('--manifest',
                        default='reports/nba_historical/dataset_manifest.json')
    parser.add_argument('--boundary', type=int, default=OUR_FIRST_SEASON)
    args = parser.parse_args(argv)

    source = Path(args.source)
    if not source.exists():
        print(f'::error::No dataset at {source}')
        return 2
    manifest_path = Path(args.manifest)
    manifest = (json.loads(manifest_path.read_text())
                if manifest_path.exists() else {})

    connection = connect_readonly(source)
    try:
        rows, counts = read_games(connection, boundary=args.boundary)
    except sqlite3.OperationalError as error:
        print(f'::error::The dataset does not have the columns this extract '
              f'needs: {error}')
        return 1
    finally:
        connection.close()

    problems = check(rows, counts, boundary=args.boundary)
    if problems:
        for problem in problems:
            print(f'::error::{problem}')
        return 1

    provenance = write_extract(Path(args.out), rows, counts,
                               manifest=manifest)
    print(f"Extracted {provenance['games']:,} games over "
          f"{provenance['season_count']} seasons "
          f"({provenance['seasons'][0]}-{provenance['seasons'][1]}), "
          f"{provenance['teams']} provider teams.")
    for phase, count in provenance['by_season_type'].items():
        print(f'  {count:,} {phase}')
    for reason, count in sorted(provenance['rows_not_kept'].items()):
        print(f"  not kept, {reason.replace('_', ' ')}: {count:,}")
    print(f"Written to {args.out}")
    return 0


if __name__ == '__main__':
    sys.exit(main())


def season_shape(path: Path = None) -> dict:
    """What the committed extract actually holds, season by season.

    The publish gate needs to know how many clubs a 1954 season had and how
    many games it played, and neither is a thing to recall: the league
    changed size almost every year, and five seasons in this source hold
    only their playoffs. So the answer is READ BACK FROM THE EXTRACT the
    ratings were built from. A gate that checks an export against the
    archive behind it cannot drift away from it.
    """
    path = Path(path or (DEFAULT_OUT / GAMES_FILE))
    shape: dict[int, dict] = {}
    for row in read_extract(path):
        season = shape.setdefault(int(row['season']),
                                  {'clubs': set(), 'games': 0, 'regular': 0,
                                   'postseason': 0})
        season['games'] += 1
        if row['season_type'] == 'regular':
            season['regular'] += 1
        elif row['season_type'] == 'postseason':
            season['postseason'] += 1
        season['clubs'].add(int(row['home_provider_team_id']))
        season['clubs'].add(int(row['away_provider_team_id']))
    return {season: {'clubs': len(value['clubs']), 'games': value['games'],
                     'regular': value['regular'],
                     'postseason': value['postseason']}
            for season, value in sorted(shape.items())}
