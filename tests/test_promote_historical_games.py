"""Taking the staged archive out of staging, without changing what it says.

The errors worth guarding here are the quiet ones: a game dropped because
nobody could tell what division it was played at, a school silently
renamed on the way out, and `rateable` creeping outwards from "both sides
were major-college that season" to "nothing says otherwise". The archive
has to come out the same size it went in, and the rating cut has to be
the narrow one.
"""

import csv
import importlib.util
import json
import sqlite3
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).parent.parent
SCRIPT = ROOT / 'scripts/promote_historical_games.py'


def load():
    spec = importlib.util.spec_from_file_location('promote_historical_games',
                                                  SCRIPT)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


promote = load()


@pytest.fixture
def archive(tmp_path):
    path = tmp_path / 'historical_staging.db'
    db = sqlite3.connect(path)
    db.executescript("""
    CREATE TABLE archive_games (
        source TEXT NOT NULL, source_game_id TEXT NOT NULL,
        season INTEGER NOT NULL, season_type TEXT, start_date TEXT,
        home_name_raw TEXT, away_name_raw TEXT,
        home_score INTEGER, away_score INTEGER, neutral_site INTEGER,
        home_classification TEXT, away_classification TEXT,
        home_conference TEXT, away_conference TEXT, venue TEXT,
        source_payload_json TEXT NOT NULL, payload_sha256 TEXT NOT NULL,
        PRIMARY KEY (source, source_game_id));
    """)
    db.commit()
    db.close()
    return path


def game(path, gid, home, away, season=1950, home_class='fbs',
         away_class='fbs', home_score=21, away_score=7, payload=None,
         start_date=None):
    payload = {'id': gid, 'week': 3} if payload is None else payload
    body = json.dumps(payload, sort_keys=True, separators=(',', ':'))
    db = sqlite3.connect(path)
    with db:
        db.execute('INSERT INTO archive_games VALUES '
                   '(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)',
                   ('cfbd', str(gid), season, 'regular',
                    start_date or f'{season}-10-04T00:00:00.000Z',
                    home, away, home_score, away_score, 0,
                    home_class, away_class, None, None, None, body,
                    f'sha{gid}'))
    db.close()


def promoted(tmp_path, archive, first=1869, last=1979):
    out = tmp_path / 'out'
    summary = promote.write(out, promote.read_only(archive),
                            sqlite3.connect(':memory:'), first, last)
    rows = {}
    for path in sorted(out.glob('games_*.csv')):
        rows[int(path.stem.split('_')[1])] = list(csv.DictReader(path.open()))
    return summary, rows, out


def test_every_staged_game_is_written_whatever_division(tmp_path, archive):
    game(archive, 1, 'Yale', 'Princeton')
    game(archive, 2, 'Yale', 'Wesleyan', away_class='ii')
    game(archive, 3, 'Haverford', 'Swarthmore', home_class='iii',
         away_class='iii')
    game(archive, 4, 'Yale', 'Fordham', home_class='', away_class='')
    summary, rows, _ = promoted(tmp_path, archive)
    # Four staged, four written. Dropping the unclassified ones would make
    # the archive quieter than the source it is copied from.
    assert summary['games'] == 4
    assert len(rows[1950]) == 4


def test_rateable_only_where_both_sides_were_major_that_season(tmp_path,
                                                               archive):
    game(archive, 1, 'Yale', 'Princeton')
    game(archive, 2, 'Yale', 'Wesleyan', away_class='ii')
    game(archive, 3, 'Haverford', 'Swarthmore', home_class='iii',
         away_class='iii')
    summary, rows, _ = promoted(tmp_path, archive)
    by_id = {row['source_game_id']: row for row in rows[1950]}
    assert by_id['1']['rateable'] == '1'
    assert by_id['2']['rateable'] == '0'
    assert by_id['3']['rateable'] == '0'
    assert summary['rateable_games'] == 1


def test_an_unlabelled_game_is_not_rateable(tmp_path, archive):
    # Silence is not membership. This is the one that decides whether a
    # rating quietly swallows the whole of early football.
    game(archive, 1, 'Yale', 'Princeton', home_class='', away_class='')
    summary, rows, _ = promoted(tmp_path, archive)
    assert rows[1950][0]['home_eligibility'] == 'unknown'
    assert rows[1950][0]['rateable'] == '0'
    assert summary['rateable_games'] == 0


def test_a_game_with_no_score_is_not_rateable(tmp_path, archive):
    game(archive, 1, 'Yale', 'Princeton', away_score=None)
    _, rows, _ = promoted(tmp_path, archive)
    assert rows[1950][0]['away_score'] == ''
    assert rows[1950][0]['rateable'] == '0'


def test_eligibility_is_decided_season_by_season(tmp_path, archive):
    # Membership moved. A school major in 1950 need not be in 1968, and the
    # 1968 verdict must not travel back to the 1950 row.
    game(archive, 1, 'Chicago', 'Michigan', season=1950)
    game(archive, 2, 'Chicago', 'Michigan', season=1968, home_class='iii')
    _, rows, _ = promoted(tmp_path, archive)
    assert rows[1950][0]['rateable'] == '1'
    assert rows[1968][0]['rateable'] == '0'
    assert rows[1968][0]['home_eligibility'] == 'lower_division'
    assert rows[1968][0]['away_eligibility'] == 'major_college'


def test_raw_school_names_are_written_through_untouched(tmp_path, archive):
    game(archive, 1, 'Carlisle', 'Pennsylvania')
    _, rows, _ = promoted(tmp_path, archive)
    assert rows[1950][0]['home_name_raw'] == 'Carlisle'
    assert rows[1950][0]['away_name_raw'] == 'Pennsylvania'


def test_the_week_comes_from_the_payload(tmp_path, archive):
    game(archive, 1, 'Yale', 'Princeton', payload={'id': 1, 'week': 7})
    game(archive, 2, 'Yale', 'Harvard', payload={'id': 2})
    _, rows, _ = promoted(tmp_path, archive)
    by_id = {row['source_game_id']: row for row in rows[1950]}
    assert by_id['1']['week'] == '7'
    # No week recorded is an empty cell, not a counted-up one: the source
    # never claimed a schedule position for this game.
    assert by_id['2']['week'] == ''


def test_an_unreadable_payload_still_yields_a_row(tmp_path, archive):
    game(archive, 1, 'Yale', 'Princeton', payload=None)
    db = sqlite3.connect(archive)
    with db:
        db.execute("UPDATE archive_games SET source_payload_json = 'not json'")
    db.close()
    _, rows, _ = promoted(tmp_path, archive)
    assert rows[1950][0]['week'] == ''
    assert rows[1950][0]['home_name_raw'] == 'Yale'


def test_one_file_a_season_and_the_eligibility_beside_it(tmp_path, archive):
    game(archive, 1, 'Yale', 'Princeton', season=1901)
    game(archive, 2, 'Yale', 'Princeton', season=1902)
    summary, rows, out = promoted(tmp_path, archive)
    assert sorted(rows) == [1901, 1902]
    assert summary['seasons_written'] == 2
    table = list(csv.DictReader((out / 'eligibility_1901.csv').open()))
    assert {(row['season'], row['team_raw']) for row in table} == {
        ('1901', 'Yale'), ('1901', 'Princeton')}


def test_promoting_part_of_the_range_leaves_the_rest_alone(tmp_path, archive):
    # A shared eligibility table would be rewritten with the requested
    # seasons alone while every other season's games stayed on disk,
    # leaving games whose evidence had been deleted.
    game(archive, 1, 'Yale', 'Princeton', season=1901)
    game(archive, 2, 'Yale', 'Princeton', season=1950)
    _, _, out = promoted(tmp_path, archive)
    promote.write(out, promote.read_only(archive),
                  sqlite3.connect(':memory:'), 1940, 1960)
    assert (out / 'games_1901.csv').exists()
    kept = list(csv.DictReader((out / 'eligibility_1901.csv').open()))
    assert {row['team_raw'] for row in kept} == {'Yale', 'Princeton'}


def test_the_rateable_schools_are_listed_for_review(tmp_path, archive):
    # These are the names that need a place in the registry before a rating
    # can read them, so the run has to name them rather than count them.
    game(archive, 1, 'Carlisle', 'Pennsylvania')
    game(archive, 2, 'Haverford', 'Swarthmore', home_class='iii',
         away_class='iii')
    summary, _, _ = promoted(tmp_path, archive)
    assert summary['rateable_schools'] == ['Carlisle', 'Pennsylvania']


@pytest.mark.parametrize('first,last', [(1868, 1979), (1869, 1980),
                                        (1960, 1950)])
def test_a_range_outside_the_archive_is_refused(tmp_path, archive, first,
                                                last):
    with pytest.raises(ValueError):
        promoted(tmp_path, archive, first, last)


def test_the_range_is_honoured(tmp_path, archive):
    game(archive, 1, 'Yale', 'Princeton', season=1901)
    game(archive, 2, 'Yale', 'Princeton', season=1950)
    summary, rows, _ = promoted(tmp_path, archive, 1940, 1960)
    assert sorted(rows) == [1950]
    assert summary['games'] == 1
