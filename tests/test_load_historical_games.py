"""Loading the archive into the table every rating reads.

The games table is the claim that a game counts. So the tests here are
about what must NOT reach it -- a game the provider never classified, a
game missing a score -- and about the two things that would corrupt what
is already there: a repeated id overwriting a modern game, and a school
quietly skipped because its row went missing.
"""

import csv
import sqlite3
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).parent.parent
sys.path.insert(0, str(ROOT / 'src'))

import load_historical_games as loader  # noqa: E402

FIELDS = ['source', 'source_game_id', 'season', 'season_type', 'week', 'date',
          'home_name_raw', 'away_name_raw', 'home_score', 'away_score',
          'neutral_site', 'venue', 'home_conference', 'away_conference',
          'home_classification', 'away_classification', 'home_eligibility',
          'away_eligibility', 'rateable', 'payload_sha256']


@pytest.fixture
def db():
    connection = sqlite3.connect(':memory:')
    connection.executescript("""
        CREATE TABLE teams (team_id INTEGER PRIMARY KEY, team_name TEXT NOT NULL,
                            short_name TEXT, state TEXT);
        CREATE TABLE team_aliases (alias TEXT, team_name TEXT);
        CREATE TABLE games (
            game_id INTEGER PRIMARY KEY, season_year INTEGER NOT NULL,
            week INTEGER, game_date TEXT,
            home_team_id INTEGER NOT NULL, away_team_id INTEGER NOT NULL,
            home_score INTEGER, away_score INTEGER,
            went_ot INTEGER NOT NULL CHECK (went_ot IN (0,1)),
            neutral_site INTEGER NOT NULL DEFAULT 0
                CHECK (neutral_site IN (0,1)),
            is_playoff INTEGER NOT NULL CHECK (is_playoff IN (0,1)),
            is_nit INTEGER NOT NULL CHECK (is_nit IN (0,1)),
            game_phase TEXT NOT NULL
                CHECK (game_phase IN ('regular','bowl','cfp')),
            game_phase_check TEXT, venue_text TEXT);
    """)
    for name in ('Princeton', 'Rutgers', 'Yale', 'Harvard'):
        connection.execute('INSERT INTO teams (team_name) VALUES (?)', (name,))
    connection.commit()
    return connection


def archive(tmp_path, rows, season=1950):
    directory = tmp_path / 'historical'
    directory.mkdir(exist_ok=True)
    path = directory / f'games_{season}.csv'
    existing = list(csv.DictReader(path.open())) if path.exists() else []
    with path.open('w', newline='') as handle:
        writer = csv.DictWriter(handle, fieldnames=FIELDS)
        writer.writeheader()
        writer.writerows(existing + rows)
    return directory


def row(gid, home='Princeton', away='Rutgers', season=1950, rateable=1,
        season_type='regular', week=3, home_score=6, away_score=4,
        neutral='0', venue='', date=None):
    return {'source': 'cfbd', 'source_game_id': gid, 'season': season,
            'season_type': season_type, 'week': week,
            'date': date or f'{season}-11-06',
            'home_name_raw': home, 'away_name_raw': away,
            'home_score': home_score, 'away_score': away_score,
            'neutral_site': neutral, 'venue': venue, 'home_conference': '',
            'away_conference': '', 'home_classification': 'fbs',
            'away_classification': 'fbs', 'home_eligibility': 'major_college',
            'away_eligibility': 'major_college', 'rateable': rateable,
            'payload_sha256': f'sha{gid}'}


def games(db):
    return list(db.execute('SELECT game_id, season_year, week, game_date, '
                           'home_score, away_score, went_ot, neutral_site, '
                           'game_phase FROM games ORDER BY game_id'))


def test_a_rateable_game_is_loaded(db, tmp_path):
    counts = loader.load(db, archive(tmp_path, [row(1)]))
    assert counts['inserted'] == 1
    assert games(db) == [(1, 1950, 3, '1950-11-06', 6, 4, 0, 0, 'regular')]


def test_a_game_that_is_not_rateable_never_reaches_the_table(db, tmp_path):
    # The whole point of the column. A game nobody classified is archived
    # and shown, and must not turn up in anything that rates teams.
    counts = loader.load(db, archive(tmp_path, [row(1, rateable=0)]))
    assert counts == {'inserted': 0, 'already_present': 0, 'not_rateable': 1}
    assert games(db) == []


def test_a_postseason_game_of_this_era_is_a_bowl(db, tmp_path):
    # There was no playoff before 1980, so 'cfp' would be an invention.
    loader.load(db, archive(tmp_path, [row(1, season_type='postseason')]))
    assert games(db)[0][-1] == 'bowl'


def test_no_game_in_this_range_went_to_overtime(db, tmp_path):
    # College football had no overtime rule until 1996: a tie stands.
    loader.load(db, archive(tmp_path,
                            [row(1, home_score=7, away_score=7)]))
    assert games(db)[0][4:7] == (7, 7, 0)


def test_a_school_with_no_row_stops_the_load(db, tmp_path):
    # The modern loader skips an unresolvable name as a non-FBS opponent.
    # Here it means the reviewed program list has gone stale, and skipping
    # would drop a rated game without saying so.
    with pytest.raises(ValueError, match='Carlisle'):
        loader.load(db, archive(tmp_path, [row(1, home='Carlisle')]))


def test_a_school_reached_by_alias_is_loaded(db, tmp_path):
    db.execute("INSERT INTO team_aliases (alias, team_name) "
               "VALUES ('Queens College', 'Rutgers')")
    loader.load(db, archive(tmp_path, [row(1, away='Queens College')]))
    rutgers = db.execute("SELECT team_id FROM teams WHERE team_name='Rutgers'"
                         ).fetchone()[0]
    assert db.execute('SELECT away_team_id FROM games').fetchone()[0] == rutgers


def test_loading_twice_does_not_double_the_archive(db, tmp_path):
    directory = archive(tmp_path, [row(1), row(2, home='Yale', away='Harvard')])
    loader.load(db, directory)
    counts = loader.load(db, directory)
    assert counts['inserted'] == 0 and counts['already_present'] == 2
    assert len(games(db)) == 2


def test_a_bad_value_is_raised_rather_than_counted_as_a_duplicate(db,
                                                                   tmp_path):
    # INSERT OR IGNORE would swallow this as readily as a repeated id and
    # report the game as one already present.
    with pytest.raises(sqlite3.IntegrityError):
        loader.load(db, archive(tmp_path, [row(1, neutral='2')]))


def test_a_missing_week_loads_as_week_zero(db, tmp_path):
    loader.load(db, archive(tmp_path, [row(1, week='')]))
    assert games(db)[0][2] == 0


def test_only_the_seasons_asked_for_are_loaded(db, tmp_path):
    archive(tmp_path, [row(1, season=1901)], season=1901)
    directory = archive(tmp_path, [row(2, season=1950)], season=1950)
    counts = loader.load(db, directory, 1940, 1960)
    assert counts['inserted'] == 1
    assert games(db)[0][1] == 1950


@pytest.mark.parametrize('first,last', [(1868, 1979), (1869, 1980),
                                        (1960, 1950)])
def test_a_range_outside_the_archive_is_refused(db, tmp_path, first, last):
    with pytest.raises(ValueError):
        loader.load(db, archive(tmp_path, [row(1)]), first, last)


def test_the_pipeline_loads_the_archive():
    # A loader nothing invokes loads nothing, and this one is invoked from
    # the pipeline rather than from a workflow of its own.
    body = (ROOT / 'run_pipeline.py').read_text()
    assert 'src/load_historical_games.py' in body


def test_it_loads_into_the_repository_schema_itself(tmp_path):
    # The fixture above is hand-written and happens to carry every column
    # this loader writes. sql/schema.sql does not: venue_text is an
    # additive migration the modern loader makes when it runs, so a
    # loader that assumed it would work only on a database a modern
    # season had already been loaded into.
    connection = sqlite3.connect(':memory:')
    connection.executescript((ROOT / 'sql/schema.sql').read_text())
    for name in ('Princeton', 'Rutgers'):
        connection.execute('INSERT INTO teams (team_name) VALUES (?)', (name,))
    connection.commit()
    counts = loader.load(connection, archive(tmp_path, [row(1)]))
    assert counts['inserted'] == 1
    assert connection.execute('SELECT venue_text FROM games').fetchone() == (None,)


def test_an_id_already_used_by_another_season_is_an_error_not_a_skip(db, tmp_path):
    # The archive keys a game by the source's own id, and modern CFBD ids run
    # down into the same range (the lowest in use is 49660). A collision must
    # stop the load, not be counted as a game already present and the archive
    # game lost.
    db.execute(
        "INSERT INTO games (game_id, season_year, week, game_date, home_team_id,"
        " away_team_id, home_score, away_score, went_ot, neutral_site,"
        " is_playoff, is_nit, game_phase) VALUES (4242, 2024, 1, '2024-09-01',"
        " 1, 2, 7, 3, 0, 0, 0, 0, 'regular')")
    db.commit()
    with pytest.raises(sqlite3.IntegrityError):
        loader.load(db, archive(tmp_path, [row(4242)]))


def test_the_same_archive_game_loaded_twice_is_counted_not_refused(db, tmp_path):
    directory = archive(tmp_path, [row(7)])
    assert loader.load(db, directory)['inserted'] == 1
    assert loader.load(db, directory) == {
        'inserted': 0, 'already_present': 1, 'not_rateable': 0}
