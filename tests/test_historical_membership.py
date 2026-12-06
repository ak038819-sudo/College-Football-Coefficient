"""Conference membership for the seasons the archive reaches.

Membership was only ever derived from the modern games files, so every
team-season before 1980 arrived with no conference at all -- 9,279 of
them, and a team page that names no conference for 1950 is a page with a
hole in it. The archive carries the same conference fields underneath,
under its own column names, so the derivation reads it too.

What must not slip: reading an unrateable row, which is a team-season
nobody classified at the top level and so has no membership to derive.
"""

import csv
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).parent.parent
sys.path.insert(0, str(ROOT / 'src'))

import derive_membership_from_games as derive  # noqa: E402

HISTORICAL_FIELDS = [
    'source', 'source_game_id', 'season', 'season_type', 'week', 'date',
    'home_name_raw', 'away_name_raw', 'home_score', 'away_score',
    'neutral_site', 'venue', 'home_conference', 'away_conference',
    'home_classification', 'away_classification', 'home_eligibility',
    'away_eligibility', 'rateable', 'payload_sha256']


@pytest.fixture
def raw(tmp_path, monkeypatch):
    (tmp_path / 'historical').mkdir()
    monkeypatch.setattr(derive, 'RAW_DIR', tmp_path)
    monkeypatch.setattr(derive, 'HISTORICAL_DIR', tmp_path / 'historical')
    return tmp_path


def historical(raw, season, rows):
    path = raw / 'historical' / f'games_{season}.csv'
    with path.open('w', newline='') as handle:
        writer = csv.DictWriter(handle, fieldnames=HISTORICAL_FIELDS)
        writer.writeheader()
        for home, away, home_conf, away_conf, rateable in rows:
            writer.writerow({f: '' for f in HISTORICAL_FIELDS} | {
                'season': season, 'home_name_raw': home, 'away_name_raw': away,
                'home_conference': home_conf, 'away_conference': away_conf,
                'rateable': rateable})


def modern(raw, season, rows):
    path = raw / f'games_{season}.csv'
    with path.open('w', newline='') as handle:
        writer = csv.DictWriter(handle, fieldnames=[
            'home_team', 'away_team', 'home_conference', 'away_conference'])
        writer.writeheader()
        for home, away, home_conf, away_conf in rows:
            writer.writerow({'home_team': home, 'away_team': away,
                             'home_conference': home_conf,
                             'away_conference': away_conf})


def test_a_pre_1980_season_gets_its_conferences_from_the_archive(raw):
    historical(raw, 1950, [('Oklahoma', 'Texas', 'Big Seven', 'SWC', '1'),
                           ('Yale', 'Harvard', 'Ivy', 'Ivy', '1')])
    result, ambiguous = derive.derive_for_year(1950)
    assert result == {'Oklahoma': 'Big Seven', 'Texas': 'SWC',
                      'Yale': 'Ivy', 'Harvard': 'Ivy'}
    assert ambiguous == []


def test_a_game_that_is_not_rateable_votes_for_nothing(raw):
    # The season was never classified at the top level for that team, so
    # there is no top-level membership to read off it.
    historical(raw, 1950, [('Oklahoma', 'Texas', 'Big Seven', 'SWC', '1'),
                           ('Haverford', 'Swarthmore', 'MAC', 'MAC', '0')])
    result, _ = derive.derive_for_year(1950)
    assert set(result) == {'Oklahoma', 'Texas'}


def test_the_modern_file_still_wins_where_there_is_one(raw):
    # Both exist only by accident, and the modern one carries resolved
    # names; reading the archive instead would reintroduce raw ones.
    modern(raw, 1980, [('Oklahoma', 'Texas', 'Big Eight', 'SWC')])
    historical(raw, 1980, [('Oklahoma', 'Texas', 'WRONG', 'WRONG', '1')])
    result, _ = derive.derive_for_year(1980)
    assert result == {'Oklahoma': 'Big Eight', 'Texas': 'SWC'}


def test_a_season_in_neither_place_derives_nothing(raw):
    assert derive.derive_for_year(1871) == ({}, [])


def test_the_mode_still_decides_and_a_tie_is_still_flagged(raw):
    historical(raw, 1960, [('Army', 'Navy', 'A', 'Ind', '1'),
                           ('Army', 'Pittsburgh', 'A', 'Ind', '1'),
                           ('Army', 'Yale', 'B', 'Ivy', '1'),
                           ('Rice', 'Navy', 'X', 'Ind', '1'),
                           ('Rice', 'Yale', 'Y', 'Ivy', '1')])
    result, ambiguous = derive.derive_for_year(1960)
    assert result['Army'] == 'A'
    assert [team for team, _ in ambiguous] == ['Rice']


# --- the shipped snapshots -------------------------------------------

def test_every_season_the_archive_reaches_has_a_membership_snapshot():
    archive = {int(p.stem.split('_')[1])
               for p in (ROOT / 'data/raw/historical').glob('games_*.csv')}
    snapshots = {int(p.stem.split('_')[1])
                 for p in (ROOT / 'data/raw').glob('membership_*.csv')
                 if p.stem.split('_')[1].isdigit()}
    assert archive and archive <= snapshots, sorted(archive - snapshots)


def test_no_shipped_snapshot_names_an_empty_conference():
    for path in sorted((ROOT / 'data/raw').glob('membership_19[0-7]*.csv')):
        for row in csv.DictReader(path.open()):
            assert row['conference_real'].strip(), (path.name, row)
