"""The old programs get a row, and no modern school gets a second one.

A rating cannot read a game whose teams it cannot name, and the registry
holds today's top division and nothing else -- so 1869-1979 arrives with
150 schools that have nowhere to go. The risk in fixing that is not the
insert, it is the duplicate: a second Princeton, or a historical name
that already reaches a modern team through an alias, would split one
program's record in two and nothing downstream would complain.
"""

import csv
import sqlite3
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).parent.parent
sys.path.insert(0, str(ROOT / 'src'))

import bootstrap_league_db as bootstrap  # noqa: E402
from team_identity import canonical_name  # noqa: E402

FILE = ROOT / 'data/reference/historical_programs.csv'


@pytest.fixture
def db():
    connection = sqlite3.connect(':memory:')
    connection.executescript("""
        CREATE TABLE teams (team_id INTEGER PRIMARY KEY, team_name TEXT NOT NULL,
                            short_name TEXT, state TEXT);
        CREATE TABLE team_aliases (alias TEXT, team_name TEXT);
    """)
    return connection


def file_with(tmp_path, names):
    path = tmp_path / 'programs.csv'
    with path.open('w', newline='') as handle:
        writer = csv.writer(handle)
        writer.writerow(['team_name', 'first_season', 'last_season',
                         'seasons', 'games', 'classifications', 'conferences'])
        for name in names:
            writer.writerow([name, 1900, 1950, 10, 40, 'fbs', ''])
    return path


def names_in(db):
    return {row[0] for row in db.execute('SELECT team_name FROM teams')}


def test_a_school_with_no_row_gets_one(db, tmp_path):
    added, known = bootstrap.add_historical_programs(
        db, file_with(tmp_path, ['Princeton', 'Carlisle']))
    assert (added, known) == (2, 0)
    assert names_in(db) == {'Princeton', 'Carlisle'}


def test_a_school_that_already_has_a_row_does_not_get_a_second(db, tmp_path):
    db.execute("INSERT INTO teams (team_name) VALUES ('Princeton')")
    added, known = bootstrap.add_historical_programs(
        db, file_with(tmp_path, ['Princeton', 'Carlisle']))
    assert (added, known) == (1, 1)
    assert names_in(db) == {'Princeton', 'Carlisle'}


def test_a_name_that_reaches_a_team_by_alias_is_not_inserted(db, tmp_path):
    # The duplicate this is really about: the school is already in the
    # database under another spelling, so inserting the historical one
    # would split one program's record in two.
    db.execute("INSERT INTO teams (team_name) VALUES ('Massachusetts')")
    db.execute("INSERT INTO team_aliases (alias, team_name) "
               "VALUES ('UMass', 'Massachusetts')")
    added, known = bootstrap.add_historical_programs(
        db, file_with(tmp_path, ['UMass']))
    assert (added, known) == (0, 1)
    assert names_in(db) == {'Massachusetts'}


def test_a_name_reaching_two_different_teams_raises(db, tmp_path):
    db.execute("INSERT INTO teams (team_name) VALUES ('Pacific')")
    db.execute("INSERT INTO teams (team_name) VALUES ('Pacific (CA)')")
    db.execute("INSERT INTO team_aliases (alias, team_name) "
               "VALUES ('Pacific', 'Pacific (CA)')")
    with pytest.raises(ValueError):
        bootstrap.add_historical_programs(db, file_with(tmp_path, ['Pacific']))


def test_running_it_twice_adds_nothing_the_second_time(db, tmp_path):
    path = file_with(tmp_path, ['Princeton', 'Carlisle'])
    bootstrap.add_historical_programs(db, path)
    added, known = bootstrap.add_historical_programs(db, path)
    assert (added, known) == (0, 2)
    assert len(names_in(db)) == 2


def test_a_repeated_name_in_the_file_is_refused(tmp_path):
    with pytest.raises(ValueError):
        bootstrap.historical_programs(file_with(tmp_path,
                                                ['Yale', 'Harvard', 'Yale']))


def test_an_empty_file_is_refused(tmp_path):
    with pytest.raises(ValueError):
        bootstrap.historical_programs(file_with(tmp_path, []))


# --- the shipped file itself -------------------------------------------

def shipped():
    return list(csv.DictReader(FILE.open()))


def test_the_shipped_file_is_the_reviewed_hundred_and_fifty():
    rows = shipped()
    assert len(rows) == 150
    assert len({row['team_name'] for row in rows}) == 150


def test_no_shipped_name_is_already_a_modern_team():
    # The registry is the reviewed list of today's top division. A name
    # that resolves there is the same school, and belongs in that row.
    clashes = [row['team_name'] for row in shipped()
               if canonical_name(row['team_name'])]
    assert clashes == []


def test_every_shipped_program_carries_the_evidence_it_was_admitted_on():
    for row in shipped():
        first, last = int(row['first_season']), int(row['last_season'])
        assert 1869 <= first <= last <= 1979, row['team_name']
        assert int(row['seasons']) >= 1, row['team_name']
        assert int(row['games']) >= 1, row['team_name']
        # Admitted because the provider called it top division at the
        # time, not because it merely appears in the archive.
        assert 'fbs' in row['classifications'], row['team_name']
