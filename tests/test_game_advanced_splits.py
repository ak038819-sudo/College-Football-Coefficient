"""The per-game rushing/passing splits on their way out to the game page.

`game_team_advanced` has carried twelve play-type columns that reached nothing
published; these drive the exporter that puts the six offensive ones on a game
page. The failures worth guarding are the ones a reader could not detect: one
team's splits under the other team's name, a metric the provider did not
report written as a zero, and a shard written where the page does not look.
"""
from __future__ import annotations

import sqlite3
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'src'))

import export_static_data as esd  # noqa: E402

SPLITS = esd.GAME_SPLIT_COLUMNS
ALL_COLUMNS = ['game_id', 'team_id', 'season_year'] + SPLITS


def _db(rows=((500, 1, 2024, 0.5, 0.21, 1.4, 0.4, 0.11, 1.9),
              (500, 2, 2024, 0.3, -0.05, 1.1, 0.35, 0.02, 1.2))):
    conn = sqlite3.connect(':memory:')
    conn.executescript("""
        CREATE TABLE games (game_id INTEGER PRIMARY KEY, season_year INTEGER,
                            home_team_id INTEGER, away_team_id INTEGER);
        INSERT INTO games VALUES (500, 2024, 1, 2);
    """)
    conn.execute('CREATE TABLE game_team_advanced (' +
                 ', '.join(c + (' INTEGER' if c in ALL_COLUMNS[:3] else ' REAL')
                           for c in ALL_COLUMNS) + ')')
    conn.executemany(
        'INSERT INTO game_team_advanced VALUES (' + ','.join('?' * len(ALL_COLUMNS)) + ')',
        rows)
    return conn


def test_the_six_exported_columns_are_the_offensive_splits():
    """Offence only: a team's def_* split is its opponent's off_* split
    exactly in all 45,468 rows of data/raw/game_advanced_*.csv, so a second
    set of columns would publish the same numbers twice."""
    assert esd.GAME_SPLIT_FIELDS == ['rush_success_rate', 'rush_ppa', 'rush_explosiveness',
                                     'pass_success_rate', 'pass_ppa', 'pass_explosiveness']
    assert SPLITS == ['off_' + field for field in esd.GAME_SPLIT_FIELDS]
    assert not [c for c in SPLITS if c.startswith('def_')]


def test_each_team_lands_on_its_own_side_in_the_manifest_order():
    payload = esd.build_game_splits(_db())
    assert payload[2024]['500'] == {'home': [0.5, 0.21, 1.4, 0.4, 0.11, 1.9],
                                    'away': [0.3, -0.05, 1.1, 0.35, 0.02, 1.2]}


def test_a_team_in_neither_side_of_its_game_is_left_out_not_guessed():
    conn = _db()
    conn.execute('INSERT INTO game_team_advanced VALUES (' +
                 ','.join('?' * len(ALL_COLUMNS)) + ')',
                 (500, 7, 2024, 0.9, 0.9, 0.9, 0.9, 0.9, 0.9))
    payload = esd.build_game_splits(conn)
    assert set(payload[2024]['500']) == {'home', 'away'}


def test_a_side_the_provider_did_not_split_is_absent_not_a_row_of_zeros():
    """"CFBD measured the game but not the splits" and "the offence gained
    nothing" are different facts, and only one of them is true here."""
    conn = _db(rows=((500, 1, 2024, None, None, None, None, None, None),
                     (500, 2, 2024, 0.3, -0.05, 1.1, 0.35, 0.02, 1.2)))
    payload = esd.build_game_splits(conn)
    assert set(payload[2024]['500']) == {'away'}
    assert 0 not in payload[2024]['500']['away']


def test_one_missing_metric_does_not_drop_the_five_that_were_measured():
    conn = _db(rows=((500, 1, 2024, 0.5, 0.21, 1.4, 0.4, 0.11, None),))
    assert esd.build_game_splits(conn)[2024]['500']['home'] == \
        [0.5, 0.21, 1.4, 0.4, 0.11, None]


def test_a_game_neither_side_split_is_not_in_the_payload_at_all():
    conn = _db(rows=((500, 1, 2024, None, None, None, None, None, None),
                     (500, 2, 2024, None, None, None, None, None, None)))
    assert esd.build_game_splits(conn) == {}


def test_values_keep_three_decimals_rather_than_the_page_s_two():
    """Finer than anything the page prints, so a reader who sorts on them is
    not sorting on the rounding."""
    conn = _db(rows=((500, 1, 2024, 0.4166666, 0.2149, 1.40449, 0.4, 0.11, 1.9),))
    assert esd.build_game_splits(conn)[2024]['500']['home'][:3] == [0.417, 0.215, 1.404]


def test_the_export_is_empty_when_the_table_is_absent():
    conn = sqlite3.connect(':memory:')
    conn.executescript('CREATE TABLE games (game_id INTEGER, season_year INTEGER, '
                       'home_team_id INTEGER, away_team_id INTEGER);')
    assert esd.build_game_splits(conn) == {}


def test_the_export_is_empty_when_the_season_predates_the_split_columns():
    """2001-2025 are committed from a fetch that preceded these columns. The
    export must run unchanged against such a database rather than failing."""
    conn = sqlite3.connect(':memory:')
    conn.executescript("""
        CREATE TABLE games (game_id INTEGER, season_year INTEGER,
                            home_team_id INTEGER, away_team_id INTEGER);
        CREATE TABLE game_team_advanced (game_id INTEGER, team_id INTEGER,
                                         season_year INTEGER, off_ppa REAL);
    """)
    assert esd.build_game_splits(conn) == {}


def test_a_shard_is_written_where_the_box_scores_and_drives_land(tmp_path):
    """One shard rule for all four of a game page's requests: a change to one
    cannot leave another asking for a file nobody wrote."""
    files = esd.write_game_split_shards(tmp_path, 2024, {'500': {'home': [1, 2, 3, 4, 5, 6]}})
    shard = esd.box_score_shard(500)
    assert files['shards'] == esd.BOX_SCORE_SHARDS
    assert set(files['files']) == {str(shard)}
    assert files['files'][str(shard)].startswith(f'data/game_splits/2024/{shard}.js?v=')
    written = (tmp_path / '2024' / f'{shard}.js').read_text(encoding='utf-8')
    assert '__CFB_GAME_SPLITS__' in written and '"500"' in written


def test_a_negative_game_id_shards_the_way_javascript_would(tmp_path):
    """Python's % and JavaScript's disagree on a negative dividend, and the
    page computes the shard itself."""
    files = esd.write_game_split_shards(tmp_path, 2024, {'-7': {'home': [1, 2, 3, 4, 5, 6]}})
    assert list(files['files']) == [str(-7 % esd.BOX_SCORE_SHARDS)]
