"""Load the committed historical games into the archive, and prove nothing else moved.

This runs in the refresh, after `src/nba/ingest.py` has built the modern
archive from our own feed and before any rating is replayed. It reads the
committed extract — no credential, no network — resolves each provider club
through `historical_identity`, and adds the games, the fifteen clubs that
folded, and a per-season name for every club in the period.

THE GUARANTEE THIS MODULE OWES. Our own feed owns 2001-02 onward, and a
historical load must not change one row of it. That is not asserted here,
it is MEASURED: the modern seasons are counted and fingerprinted before the
load and again after it, and a difference fails the load rather than being
reported afterwards. The one thing worse than missing history is history
that quietly rewrote the present.

WHY A SEPARATE GAME KEY NAMESPACE. A modern game is
`nba:espn:game:401585612` and a historical one is `nba:nba:game:0024900001`.
The two providers number their games independently, and a shared namespace
would eventually collide — at which point an upsert would overwrite a real
game with a 1949 one and the archive would simply be wrong.

PER-SEASON NAMES ARE WRITTEN, NOT JUST THE CURRENT ONE. `team_season` is
what lets a 1958 page say St. Louis Hawks while the franchise is called
Atlanta today. The extract carries the provider's name for each game, so
the name a club went by in a season is derived from the games it played
that season rather than from a list that could disagree with them.
"""

from __future__ import annotations

import hashlib
import json
import sys
from collections import Counter
from pathlib import Path

from src.nba import historical_identity as hid
from src.nba import store
from src.nba.historical_games import (GAMES_FILE, OUR_FIRST_SEASON,
                                      PROVENANCE_FILE, read_extract)
from src.nba.identity import season_label

DEFAULT_EXTRACT = Path('data/nba/historical')
HISTORICAL_PROVIDER = hid.HISTORICAL_PROVIDER

# The phases the extract carries, as this archive names them. `play-in` is
# in the extract's vocabulary and never in its data for this period, but it
# is mapped rather than left to raise if the upstream set ever gains one.
SEASON_TYPES = {'regular': 'regular', 'postseason': 'postseason',
                'play-in': 'playin'}
AFTER_REGULAR_SEASON = frozenset({'postseason', 'playin'})


class HistoricalLoadError(RuntimeError):
    """The load would be wrong, so it did not happen."""


def historical_game_key(provider_game_id) -> str:
    return f'nba:{HISTORICAL_PROVIDER}:game:{provider_game_id}'


def to_game(row: dict) -> dict:
    """One extract row as a stored game.

    Raises rather than storing anything contradictory, in the same places
    `games.parse_row` does: a club that cannot be resolved, a team playing
    itself, a season our own feed owns, a level final score.
    """
    season = int(row['season'])
    if season >= OUR_FIRST_SEASON:
        raise HistoricalLoadError(
            f"{row['provider_game_id']}: season {season} is one our own feed "
            'owns, and a historical row must never describe it')
    home = hid.resolve(row['home_provider_team_id'])
    away = hid.resolve(row['away_provider_team_id'])
    if home['team_key'] == away['team_key']:
        raise HistoricalLoadError(
            f"{row['provider_game_id']}: a team cannot play itself "
            f"({home['team_key']})")
    kind = SEASON_TYPES.get(row['season_type'])
    if kind is None:
        raise HistoricalLoadError(
            f"{row['provider_game_id']}: unknown season type "
            f"{row['season_type']!r}")
    home_points, away_points = int(row['home_points']), int(row['away_points'])
    if home_points == away_points:
        # See `elo.outcome`. The extract refuses these too; this is the
        # second line, because a replay that met one would learn from it.
        raise HistoricalLoadError(
            f"{row['provider_game_id']}: {home_points}-{away_points}, and an "
            'NBA game cannot be drawn')
    return dict(
        game_key=historical_game_key(row['provider_game_id']),
        provider_id=f"{HISTORICAL_PROVIDER}:{row['provider_game_id']}",
        season=season,
        season_label=season_label(season),
        season_type=kind,
        postseason=1 if kind in AFTER_REGULAR_SEASON else 0,
        game_date=row['game_date'],
        # The extract has a date and no tip-off time. `tipoff_tbd` says that
        # plainly rather than a page inventing midnight.
        tipoff_utc=None,
        tipoff_tbd=1,
        # The dataset has no venue for this period, so whether a game was
        # played at a neutral site is UNCORROBORABLE here. It is left 0,
        # which is what the rating treats as an ordinary home game, and said
        # so in the docs rather than implied.
        neutral_site=0,
        completed=1,
        home_team_key=home['team_key'],
        away_team_key=away['team_key'],
        home_team_id=home['team_id'],
        away_team_id=away['team_id'],
        home_points=home_points,
        away_points=away_points,
        venue_id=None,
        venue=None,
        venue_city=None,
        venue_state=None,
        attendance=None,
        notes=None,
        rateable=1,
        exclusions=[],
    )


def team_season_rows(rows: list[dict]) -> list[dict]:
    """What each club was called in each season it played.

    The name is the one the provider used for most of that club's games
    that season, so a mid-season correction in the source does not decide
    the name on its own.
    """
    names: dict[tuple, Counter] = {}
    for row in rows:
        season = int(row['season'])
        for side in ('home', 'away'):
            club = hid.resolve(row[f'{side}_provider_team_id'])
            name = (row[f'{side}_team_name'] or '').strip()
            if not name:
                continue
            identity = (club['team_key'], season, club['team_id'],
                        club['kind'], club.get('abbreviation'))
            names.setdefault(identity, Counter())[name] += 1
    out = []
    for (team_key, season, team_id, kind, code), counted in sorted(
            names.items()):
        name = counted.most_common(1)[0][0]
        location, _, nickname = name.rpartition(' ')
        out.append({
            'team_key': team_key,
            'team_id': team_id,
            'season': season,
            # A club that folded carries its own code HERE and not only on
            # its `team` row, because `refresh_team_identity` sets a club's
            # code from its most recent season WITHOUT a COALESCE: leaving
            # this NULL would wipe the code back off again. A franchise
            # leaves it NULL on purpose, since its most recent season is a
            # modern one that has the real code.
            'abbreviation': code,
            'location': location or name,
            'nickname': nickname or None,
            'name': name,
            'conference': None,
            # The BAA and the early NBA had divisions that do not map onto
            # today's conferences, and inventing one would put the
            # Sheboygan Redskins in the East.
            'division': None,
            'logo': None,
            'logo_dark': None,
        })
    return out


# The fields of a modern game that a rating or a page reads. A change to
# any of them is a change to the present.
FINGERPRINTED = ('game_key', 'season', 'season_type', 'postseason',
                 'game_date', 'neutral_site', 'completed', 'home_team_key',
                 'away_team_key', 'home_team_id', 'away_team_id',
                 'home_points', 'away_points', 'rateable', 'exclusions')


def modern_fingerprint(connection, *, boundary: int = OUR_FIRST_SEASON) -> dict:
    """A measurement of the seasons our own feed owns.

    A count and a SHA-256 over every field a rating or a page reads, row by
    row. Taken before and after the load, so "the present was not
    rewritten" is a measurement and not a hope.

    It hashes the VALUES rather than aggregating them. Sums and key lengths
    were the first version of this, and they miss the changes most likely
    to happen by accident: swapping two teams of equal-length keys leaves
    every total identical, and so does moving a game to another date.
    """
    digest = hashlib.sha256()
    count = 0
    for row in connection.execute(
            f"SELECT {', '.join(FINGERPRINTED)} FROM game WHERE season >= ?"
            ' ORDER BY game_key', (boundary,)):
        count += 1
        digest.update(
            '\x1f'.join('' if row[name] is None else str(row[name])
                         for name in FINGERPRINTED).encode('utf-8'))
        digest.update(b'\x1e')
    return {'games': count, 'digest': digest.hexdigest()}


def upsert_defunct_teams(connection, teams: list[dict]) -> int:
    """`team` rows for the clubs that folded.

    Their own namespace and their own ids, so nothing here can collide with
    one of the thirty.
    """
    statement = (
        'INSERT INTO team (team_key, team_id, abbreviation, location,'
        ' nickname, name, conference, first_season, last_season)'
        ' VALUES (:team_key, :team_id, :abbreviation, :location, :nickname,'
        ' :name, :conference, :first_season, :last_season)'
        ' ON CONFLICT(team_key) DO UPDATE SET'
        ' abbreviation = excluded.abbreviation,'
        ' location = excluded.location, nickname = excluded.nickname,'
        ' name = excluded.name, first_season = excluded.first_season,'
        ' last_season = excluded.last_season')
    for team in teams:
        connection.execute(statement, team)
    connection.commit()
    return len(teams)


def load(connection, rows: list[dict], *,
         boundary: int = OUR_FIRST_SEASON) -> dict:
    """Add the historical games. Safe to run twice; refuses rather than guesses."""
    problems = hid.crosswalk_problems()
    if problems:
        raise HistoricalLoadError(
            'The crosswalk itself is faulty, so nothing was loaded: '
            + '; '.join(problems))

    provider_ids = {int(row[f'{side}_provider_team_id'])
                    for row in rows for side in ('home', 'away')}
    missing = hid.unresolved(provider_ids)
    if missing:
        raise HistoricalLoadError(
            f'{len(missing)} provider clubs are unruled, so nothing was '
            f'loaded: {missing}')

    before = modern_fingerprint(connection, boundary=boundary)
    games = [to_game(row) for row in rows]

    keys = [game['game_key'] for game in games]
    if len(set(keys)) != len(keys):
        raise HistoricalLoadError(
            f'{len(keys) - len(set(keys))} historical games share a game key')
    # A key the modern archive already holds would be overwritten by the
    # upsert. It cannot happen while the namespaces differ, which is the
    # point; this is what would catch the namespaces being merged.
    #
    # Intersected in Python rather than sent as an `IN (...)`: there are
    # 37,214 keys and SQLite takes a few hundred bound variables, so the
    # query would fail on the real data while passing on a fixture.
    modern = {row['game_key'] for row in connection.execute(
        'SELECT game_key FROM game WHERE season >= ?', (boundary,))}
    clash = sorted(modern & set(keys))
    if clash:
        raise HistoricalLoadError(
            f'{len(clash)} historical game keys already belong to a modern '
            f'game: {clash[:5]}')

    upsert_defunct_teams(connection, hid.defunct_team_rows(rows))
    seasons = team_season_rows(rows)
    store.upsert_team_seasons(connection, seasons)
    store.upsert_games(connection, games)
    store.refresh_team_identity(connection)

    after = modern_fingerprint(connection, boundary=boundary)
    if after != before:
        changed = {key: (before[key], after[key]) for key in before
                   if before[key] != after[key]}
        raise HistoricalLoadError(
            'The historical load changed the seasons our own feed owns, '
            f'which it must never do: {changed}')

    years = sorted({game['season'] for game in games})
    return {
        'games': len(games),
        'seasons': [years[0], years[-1]] if years else [],
        'season_count': len(years),
        'defunct_clubs': len(hid.defunct_team_rows(rows)),
        'team_seasons': len(seasons),
        'postseason': sum(game['postseason'] for game in games),
        'modern_unchanged': True,
        'modern_games': after['games'],
    }


def main(argv: list[str] | None = None) -> int:
    import argparse

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--extract', default=str(DEFAULT_EXTRACT),
                        help='The committed extract directory.')
    parser.add_argument('--database', default=None)
    parser.add_argument('--boundary', type=int, default=OUR_FIRST_SEASON)
    args = parser.parse_args(argv)

    directory = Path(args.extract)
    games_file = directory / GAMES_FILE
    if not games_file.exists():
        print(f'::error::No committed extract at {games_file}. Run '
              'nba-historical-extract.yml.')
        return 2

    rows = read_extract(games_file)
    provenance = directory / PROVENANCE_FILE
    if provenance.exists():
        record = json.loads(provenance.read_text())
        print(f"Extract: {record.get('games')} games, "
              f"{record.get('seasons')}, dataset version "
              f"{record.get('dataset_version')}, {record.get('license')}")

    connection = store.connect(args.database)
    try:
        summary = load(connection, rows, boundary=args.boundary)
    except HistoricalLoadError as error:
        print(f'::error::{error}')
        return 1
    finally:
        connection.close()

    print(f"Loaded {summary['games']:,} historical games over "
          f"{summary['season_count']} seasons "
          f"({summary['seasons'][0]}-{summary['seasons'][1]}), "
          f"{summary['postseason']:,} of them postseason.")
    print(f"{summary['defunct_clubs']} clubs that folded, "
          f"{summary['team_seasons']:,} club-seasons named.")
    print(f"The {summary['modern_games']:,} games our own feed owns are "
          'unchanged, measured before and after.')
    return 0


if __name__ == '__main__':
    sys.exit(main())
