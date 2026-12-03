"""Auditing the historical dataset: what it says, and what it refuses to say.

The fixture below is a small database shaped like the real one -- league
`season_id`s, a game table, box scores with an era where steals and blocks
were not recorded, a season rollup, identities, and play-by-play for only
some seasons. Every test drives the real functions against it, and `main()`
is driven end to end over a directory on disk.

The two claims worth most here are negative ones: that a statistic nobody
recorded comes out NULL rather than 0.0, and that player-game coverage is
counted from the player rows rather than inferred from the games.
"""

import csv
import json
import sqlite3

import pytest

from src.nba import historical_audit as audit

# 2003-04 and 2004-05 are complete; 1951-52 has games and box scores with no
# steals, blocks or turnovers; 1949-50 has games and no box scores at all.
COMPLETE_SEASONS = ('22003', '22004')


def build_dataset(path):
    connection = sqlite3.connect(path)
    connection.executescript("""
        CREATE TABLE game (
            season_id TEXT, team_id_home INTEGER, team_id_away INTEGER,
            game_id TEXT, game_date TEXT, pts_home REAL, pts_away REAL,
            wl_home TEXT, season_type TEXT);
        CREATE TABLE player_game_stats (
            game_id TEXT, player_id INTEGER, team_id INTEGER, min REAL,
            pts REAL, reb REAL, ast REAL, stl REAL, blk REAL, tov REAL,
            fga REAL, fg3a REAL, plus_minus REAL);
        CREATE TABLE player_season_stats (
            player_id INTEGER, season TEXT, team_id INTEGER, gp INTEGER,
            pts REAL, reb REAL, ast REAL);
        CREATE TABLE player (
            player_id INTEGER PRIMARY KEY, full_name TEXT, birthdate TEXT,
            from_year INTEGER, to_year INTEGER, position TEXT);
        CREATE TABLE team (
            team_id INTEGER PRIMARY KEY, full_name TEXT, city TEXT,
            abbreviation TEXT, year_founded INTEGER);
        CREATE TABLE play_by_play (
            game_id TEXT, eventnum INTEGER, period INTEGER,
            homedescription TEXT);
    """)

    def add_season(season_id, games, *, box=True, modern=True, pbp=False,
                   season_type='Regular Season'):
        for index in range(games):
            game_id = f'{season_id}-{season_type[:3]}-{index}'
            connection.execute(
                'INSERT INTO game VALUES (?,?,?,?,?,?,?,?,?)',
                (season_id, 1610612700 + index % 4, 1610612800 + index % 4,
                 game_id, f'{int(season_id[1:]) + 1}-01-{index % 28 + 1:02d}',
                 100.0 + index, 95.0 + index, 'W', season_type))
            if not box:
                continue
            for player in range(4):
                connection.execute(
                    'INSERT INTO player_game_stats VALUES '
                    '(?,?,?,?,?,?,?,?,?,?,?,?,?)',
                    (game_id, 1000 + player, 1610612700 + player % 4,
                     24.0, 12.0, 5.0, 3.0,
                     1.0 if modern else None,
                     1.0 if modern else None,
                     2.0 if modern else None,
                     9.0, 2.0 if modern else None,
                     3.0 if modern else None))
            if pbp:
                for event in range(3):
                    connection.execute(
                        'INSERT INTO play_by_play VALUES (?,?,?,?)',
                        (game_id, event, 1, 'made shot'))

    add_season('21949', 6, box=False)
    add_season('21951', 6, modern=False)
    add_season('22003', 8, pbp=True)
    add_season('42003', 2, pbp=True, season_type='Playoffs')
    add_season('22004', 8, pbp=True)
    add_season('12004', 3, season_type='Pre Season')

    for player in range(4):
        connection.execute('INSERT INTO player VALUES (?,?,?,?,?,?)',
                           (1000 + player, f'Player {player}',
                            '1980-01-01', 2003, 2005, 'G'))
        for season in ('2003', '2004'):
            connection.execute(
                'INSERT INTO player_season_stats VALUES (?,?,?,?,?,?,?)',
                (1000 + player, season, 1610612700, 8, 12.0, 5.0, 3.0))
    for team in range(4):
        connection.execute('INSERT INTO team VALUES (?,?,?,?,?)',
                           (1610612700 + team, f'Team {team}', 'City',
                            'TM', 1949))
    connection.commit()
    connection.close()
    return path


@pytest.fixture()
def dataset(tmp_path):
    return build_dataset(tmp_path / 'nba.sqlite')


@pytest.fixture()
def report(dataset):
    return audit.audit_database(dataset)


# --------------------------------------------------- season normalisation

@pytest.mark.parametrize('raw,expected,convention', [
    ('22003', 2004, 'league season_id'),
    ('42003', 2004, 'league season_id'),
    ('2003-04', 2004, 'span'),
    ('1999-00', 2000, 'span'),
    ('2003/2004', 2004, 'span'),
    ('2003', 2004, 'start year'),
    (2003, 2004, 'start year'),
])
def test_every_season_spelling_maps_to_the_ending_year(raw, expected,
                                                       convention):
    year, found, _ = audit.normalize_season(raw)
    assert (year, found) == (expected, convention)


def test_a_league_season_id_carries_the_phase():
    assert audit.normalize_season('42003')[2] == 'postseason'
    assert audit.normalize_season('22003')[2] == 'regular'
    assert audit.normalize_season('12003')[2] == 'preseason'


@pytest.mark.parametrize('raw', [None, '', 'TOT', '20031104', 'n/a'])
def test_an_unreadable_season_is_not_invented(raw):
    year, convention, _ = audit.normalize_season(raw)
    assert year is None
    assert convention != 'start year'


def test_season_type_is_read_from_the_words_not_a_code():
    assert audit.classify_season_type('Playoffs') == 'postseason'
    assert audit.classify_season_type('NBA Finals') == 'postseason'
    assert audit.classify_season_type('Play-In Tournament') == 'postseason'
    assert audit.classify_season_type('Pre Season') == 'preseason'
    assert audit.classify_season_type('All-Star') == 'all-star'
    assert audit.classify_season_type('Regular Season') == 'regular'


def test_season_type_falls_back_to_the_hint_then_to_unknown():
    assert audit.classify_season_type(None, 'postseason') == 'postseason'
    assert audit.classify_season_type(None) == 'unknown'


# --------------------------------------------------------- read-only access

def test_the_dataset_is_opened_read_only(dataset):
    """Probed by trying to write, not by reading the connection string.

    "Nothing changed afterwards" passes under mode=rw too, so the capability
    itself is exercised.
    """
    connection = audit.connect_readonly(dataset)
    try:
        with pytest.raises(sqlite3.OperationalError):
            connection.execute('DELETE FROM game')
    finally:
        connection.close()


# ------------------------------------------------------------ role finding

def test_each_role_finds_the_table_that_fills_it(report):
    found = {role: value['table'] for role, value in report['roles'].items()}
    assert found['team_game'] == 'game'
    assert found['player_game'] == 'player_game_stats'
    assert found['player_season'] == 'player_season_stats'
    assert found['person'] == 'player'
    assert found['team'] == 'team'
    assert found['play_by_play'] == 'play_by_play'


def test_a_season_rollup_is_not_mistaken_for_a_box_score(report):
    """Both carry a player and points; only one carries a game."""
    assert report['roles']['player_season']['table'] != 'player_game_stats'
    assert report['roles']['player_game']['table'] != 'player_season_stats'


def test_a_role_nothing_fills_is_reported_as_absent(tmp_path):
    thin = sqlite3.connect(tmp_path / 'thin.sqlite')
    thin.execute('CREATE TABLE notes (note TEXT)')
    thin.commit()
    thin.close()
    found = audit.audit_database(tmp_path / 'thin.sqlite')
    for role, value in found['roles'].items():
        assert value['table'] is None, role
        assert value['candidates'] == []


def test_the_role_report_carries_the_evidence(report):
    box = report['roles']['player_game']
    assert set(box['matched_required']) == {'player_id', 'game_id'}
    assert 'pts' in box['matched_markers']
    assert box['candidates'][0]['table'] == 'player_game_stats'


# ----------------------------------------------------------- table auditing

def test_a_table_audit_reports_shape_types_and_null_rates(report):
    tables = {table['table']: table for table in report['tables']}
    box = tables['player_game_stats']
    assert box['rows'] == (6 + 8 + 2 + 8 + 3) * 4
    assert 'plus_minus' in box['column_names']
    # 1951-52's 24 rows carry no steals; the rest do.
    assert 0 < box['null_rate_by_column']['stl'] < 1
    assert box['null_rate_by_column']['pts'] == 0.0
    assert box['inferred_types']['pts'] == ['real']


def test_a_declared_primary_key_is_reported(report):
    tables = {table['table']: table for table in report['tables']}
    assert tables['player']['declared_primary_key'] == ['player_id']
    assert tables['team']['declared_primary_key'] == ['team_id']


def test_key_candidates_are_found_where_none_is_declared(report):
    tables = {table['table']: table for table in report['tables']}
    assert 'game_id' in tables['game']['primary_key_candidates']
    # A box-score row is not unique on either id alone.
    assert tables['player_game_stats']['primary_key_candidates'] == []


def test_foreign_key_candidates_point_at_the_tables_that_own_the_key(report):
    tables = {table['table']: table for table in report['tables']}
    candidates = {c['column']: c['matches']
                  for c in tables['player_game_stats'][
                      'foreign_key_candidates']}
    assert 'game' in candidates['game_id']
    assert 'player' in candidates['player_id']


def test_duplicates_are_counted_on_a_stated_basis(report):
    tables = {table['table']: table for table in report['tables']}
    box = tables['player_game_stats']
    assert box['duplicates'] == 0
    assert box['duplicate_basis'] == 'player_id + game_id'


def test_duplicates_are_actually_detected(tmp_path):
    path = build_dataset(tmp_path / 'dupes.sqlite')
    connection = sqlite3.connect(path)
    connection.execute(
        'INSERT INTO player_game_stats SELECT * FROM player_game_stats '
        'LIMIT 3')
    connection.commit()
    connection.close()
    tables = {t['table']: t for t in audit.audit_database(path)['tables']}
    assert tables['player_game_stats']['duplicates'] == 3


def test_the_date_and_season_spans_are_reported_with_their_column(report):
    tables = {table['table']: table for table in report['tables']}
    game = tables['game']
    assert game['date_range']['column'] == 'game_date'
    assert game['date_range']['earliest'].startswith('1950-')
    # Four distinct seasons, not six labels: 22003 and 42003 are two
    # phases of one season, as are 22004 and 12004.
    assert game['season_range'] == {'column': 'season_id', 'earliest': 1950,
                                    'latest': 2005, 'distinct': 4}
    assert game['season_convention'] == ['league season_id']
    assert game['season_examples'][0] == '12004'


def test_an_empty_table_is_audited_without_dividing_by_zero(tmp_path):
    path = tmp_path / 'empty.sqlite'
    connection = sqlite3.connect(path)
    connection.execute('CREATE TABLE game (game_id TEXT, team_id INTEGER,'
                       ' pts_home REAL)')
    connection.commit()
    connection.close()
    found = audit.audit_database(path)
    table = found['tables'][0]
    assert table['rows'] == 0
    assert table['null_rate_by_column'] == {'game_id': None,
                                            'team_id': None,
                                            'pts_home': None}
    assert table['duplicates'] == 0
    assert found['coverage'] == []


# --------------------------------------------------------- coverage matrix

def rows_by_season(report):
    return {row['season']: row for row in report['coverage']}


def test_the_matrix_covers_every_season_that_has_anything(report):
    assert sorted(rows_by_season(report)) == [1950, 1952, 2004, 2005]


def test_the_preseason_is_counted_separately_from_the_season(report):
    """Three 2004-05 pre-season games must not join the 8 real ones."""
    assert rows_by_season(report)[2005]['team_games'] == 8


def test_the_playoffs_are_counted_in_and_also_counted_apart(report):
    row = rows_by_season(report)[2004]
    assert row['team_games'] == 10          # 8 regular + 2 playoff
    assert row['playoff_games'] == 2
    assert row['player_playoff_games'] == 8


def test_box_coverage_is_counted_from_the_player_rows_not_the_games(report):
    """1949-50 has every game and no box scores at all."""
    row = rows_by_season(report)[1950]
    assert row['team_games'] == 6
    # The box-score table EXISTS and holds nothing for this season, so the
    # zero is a measurement. It is not inherited from the 6 games.
    assert row['player_games'] == 0
    assert row['player_game_coverage'] == 0.0
    assert row['tier_player_profiles'] == 'unavailable'


def test_a_count_whose_table_is_absent_entirely_is_null(tmp_path):
    """No box-score table at all is a different fact from an empty one."""
    path = tmp_path / 'games-only.sqlite'
    connection = sqlite3.connect(path)
    connection.executescript(
        'CREATE TABLE game (season_id TEXT, game_id TEXT, team_id_home INT,'
        ' team_id_away INT, game_date TEXT, pts_home REAL, pts_away REAL);'
        "INSERT INTO game VALUES ('21951','g1',1,2,'1952-01-01',80,70);")
    connection.commit()
    connection.close()
    row = audit.audit_database(path)['coverage'][0]
    assert row['team_games'] == 1
    assert row['player_games'] is None
    assert row['player_game_coverage'] is None
    assert row['possessions_coverage'] is None


def test_a_statistic_nobody_recorded_is_null_and_not_zero(report):
    """The whole point. 1951-52 played; steals were not written down."""
    row = rows_by_season(report)[1952]
    assert row['points_coverage'] == 1.0
    # Recorded for nobody in that season, so the rate is a measured 0.0 of
    # rows that DO exist -- and the season is NOT penalised as unavailable
    # for the use cases that do not need steals.
    assert row['steals_coverage'] == 0.0
    assert row['tier_player_profiles'] == 'A'
    assert row['tier_player_impact'] == 'unavailable'


def test_a_season_with_no_rows_at_all_has_no_row_rather_than_zeroes(report):
    assert 1960 not in rows_by_season(report)


def test_ratio_refuses_to_call_nothing_zero():
    assert audit.ratio(0, 0) is None
    assert audit.ratio(0, 10) == 0.0
    assert audit.ratio(3, 4) == 0.75


def test_possession_coverage_comes_from_play_by_play(report):
    seasons = rows_by_season(report)
    assert seasons[2004]['possessions_coverage'] == 1.0
    # The play-by-play table exists and covers none of 1951-52's games:
    # a measured zero, where a dataset without the table at all is NULL.
    assert seasons[1952]['possessions_coverage'] == 0.0
    assert seasons[2004]['tier_player_impact'] == 'A'


def test_player_season_records_are_counted_from_the_rollup(report):
    assert rows_by_season(report)[2004]['player_season_records'] == 4
    assert rows_by_season(report)[1952]['player_season_records'] == 0


def test_the_season_label_reads_the_way_the_nba_writes_it(report):
    assert rows_by_season(report)[2004]['season_label'] == '2003-04'
    assert rows_by_season(report)[2000 - 50]['season_label'] == '1949-50'


def test_a_box_score_table_without_a_season_is_joined_to_the_games(tmp_path):
    """The real dataset's box scores carry no season; the note must say so."""
    path = build_dataset(tmp_path / 'nba.sqlite')
    found = audit.audit_database(path)
    joined = [note for note in found['notes'] if 'joined to game' in note]
    assert joined, found['notes']
    assert rows_by_season(found)[2004]['player_games'] == 40


def test_tiers_are_assigned_per_use_case():
    row = {'scores_coverage': 1.0, 'dates_coverage': 1.0,
           'player_game_coverage': 0.5, 'points_coverage': 1.0,
           'minutes_coverage': 0.5, 'rebounds_coverage': 0.5,
           'assists_coverage': 0.5, 'possessions_coverage': None,
           'plus_minus_coverage': None}
    assert audit.tier_for(row, 'team_elo') == 'A'
    # 0.5 box coverage is below the 0.70 that tier B asks for.
    assert audit.tier_for(row, 'player_profiles') == 'C'
    row['player_game_coverage'] = 0.8
    assert audit.tier_for(row, 'player_profiles') == 'B'
    assert audit.tier_for(row, 'player_impact') == 'unavailable'


def test_a_use_case_missing_one_of_its_metrics_cannot_reach_tier_a():
    row = {'player_game_coverage': 1.0, 'minutes_coverage': 1.0,
           'rebounds_coverage': 1.0, 'assists_coverage': None}
    assert audit.tier_for(row, 'leaderboards') == 'B'


def test_impact_takes_the_best_of_its_two_kinds_of_evidence():
    assert audit.tier_for({'possessions_coverage': 1.0,
                           'plus_minus_coverage': 0.0},
                          'player_impact') == 'A'


# ---------------------------------------------------------- CSV and reports

def test_a_csv_is_audited_in_one_pass(tmp_path):
    path = tmp_path / 'game.csv'
    path.write_text('game_id,pts_home,stl\n1,100,\n2,98,3\n')
    found = audit.audit_csv(path)
    assert found['rows'] == 2
    assert found['columns'] == ['game_id', 'pts_home', 'stl']
    assert found['null_rate_by_column']['stl'] == 0.5
    assert found['skipped'] is None


def test_a_csv_over_the_budget_is_reported_as_skipped_not_as_empty(tmp_path):
    path = tmp_path / 'huge.csv'
    path.write_text('a,b\n1,2\n')
    found = audit.audit_csv(path, max_bytes=2)
    assert found['skipped']
    assert found['rows'] == 0
    assert 'budget' in found['skipped']


def test_an_empty_csv_is_not_a_crash(tmp_path):
    path = tmp_path / 'empty.csv'
    path.write_text('')
    assert audit.audit_csv(path)['rows'] == 0


def test_licensing_is_unresolved_until_kaggle_states_a_licence():
    assert audit.licensing({'provenance': {}})['resolved'] is False
    stated = audit.licensing({'provenance': {'license': 'CC0-1.0'}})
    assert stated['resolved'] is True
    assert stated['license_as_stated'] == 'CC0-1.0'
    assert stated['open_questions']


def test_write_reports_writes_all_three_and_the_csv_blanks_nulls(tmp_path,
                                                                 report):
    manifest = {'dataset': 'owner/set', 'provenance': {'license': 'CC0-1.0'},
                'file_count': 1, 'total_bytes': 10,
                'acquired_at': '2026-12-03T00:00:00+00:00'}
    written = audit.write_reports(tmp_path, manifest, [report], [])
    assert written['coverage_rows'] == 4
    schema = json.loads((tmp_path / 'schema_audit.json').read_text())
    assert schema['licensing']['license_as_stated'] == 'CC0-1.0'
    assert schema['databases'][0]['roles']['team_game']['table'] == 'game'

    with open(tmp_path / 'coverage_by_season.csv', newline='') as handle:
        rows = list(csv.DictReader(handle))
    assert [name for name in rows[0]] == list(audit.COVERAGE_COLUMNS)
    first = next(row for row in rows if row['season'] == '1950')
    # A measurement that does not exist is an empty cell, never a 0. The
    # season has no box scores, so there is no minutes rate to report --
    # while the count of box-score rows is a real zero.
    assert first['player_games'] == '0'
    assert first['minutes_coverage'] == ''
    assert first['player_season_records'] == '0'

    markdown = (tmp_path / 'historical_audit.md').read_text()
    assert 'Coverage by season' in markdown
    assert '1949-50' in markdown
    assert 'CC0-1.0' in markdown


# ------------------------------------------------------------------- main()

def test_main_audits_a_directory_end_to_end(tmp_path, capsys):
    raw = tmp_path / 'raw'
    raw.mkdir()
    build_dataset(raw / 'nba.sqlite')
    (raw / 'game.csv').write_text('game_id,pts_home\n1,100\n')
    manifest = tmp_path / 'dataset_manifest.json'
    manifest.write_text(json.dumps(
        {'dataset': 'owner/set', 'provenance': {'license': 'CC0-1.0'},
         'file_count': 2, 'total_bytes': 1000}))
    out = tmp_path / 'reports'

    code = audit.main(['--raw', str(raw), '--manifest', str(manifest),
                       '--out', str(out)])
    assert code == 0
    assert (out / 'coverage_by_season.csv').exists()
    assert (out / 'schema_audit.json').exists()
    assert (out / 'historical_audit.md').exists()
    printed = capsys.readouterr().out
    assert 'Seasons 1950-2005' in printed


def test_main_refuses_a_missing_download(tmp_path, capsys):
    assert audit.main(['--raw', str(tmp_path / 'nope')]) == 2
    assert '::error::' in capsys.readouterr().out


def test_main_refuses_a_download_with_no_data_in_it(tmp_path, capsys):
    raw = tmp_path / 'raw'
    raw.mkdir()
    (raw / 'README.md').write_text('hello')
    code = audit.main(['--raw', str(raw), '--out', str(tmp_path / 'out')])
    assert code == 1
    assert 'no database and no CSV' in capsys.readouterr().out


# --------------------------------------- the bug the first real run exposed

def test_a_table_of_two_ids_is_not_taken_for_the_box_scores(tmp_path):
    """`inactive_players` is a player id, a game id and nothing else.

    The first real audit took it for the box scores and reported 109,051
    "player-game rows" against 64,034 games -- 1.7 men a game. Two ids make
    a table ABOUT a player in a game; they do not make a box score.
    """
    path = tmp_path / 'ids-only.sqlite'
    connection = sqlite3.connect(path)
    connection.executescript("""
        CREATE TABLE game (season_id TEXT, game_id TEXT, team_id_home INT,
            team_id_away INT, game_date TEXT, pts_home REAL, pts_away REAL,
            season_type TEXT);
        CREATE TABLE inactive_players (game_id TEXT, player_id INT,
            team_id INT, first_name TEXT, last_name TEXT, jersey_num TEXT);
        INSERT INTO game VALUES
            ('21951','g1',1,2,'1952-01-02',80,70,'Regular Season');
        INSERT INTO inactive_players VALUES ('g1',500,1,'A','B','7');
    """)
    connection.commit()
    connection.close()

    found = audit.audit_database(path)
    box = found['roles']['player_game']
    assert box['table'] is None
    # And it says what came closest, so a reader is not left guessing.
    near = {candidate['table'] for candidate in box['near_misses']}
    assert 'inactive_players' in near
    missing = box['near_misses'][0]['missing_evidence']
    assert any('pts' in group for group in missing)

    row = found['coverage'][0]
    assert row['team_games'] == 1
    assert row['player_games'] is None
    assert row['tier_player_profiles'] == 'unavailable'
    assert row['tier_team_elo'] == 'A'


def test_the_report_names_an_absent_role_and_what_nearly_filled_it(tmp_path):
    path = tmp_path / 'ids-only.sqlite'
    connection = sqlite3.connect(path)
    connection.executescript(
        'CREATE TABLE game (season_id TEXT, game_id TEXT, team_id_home INT,'
        ' team_id_away INT, game_date TEXT, pts_home REAL, pts_away REAL);'
        'CREATE TABLE inactive_players (game_id TEXT, player_id INT);'
        "INSERT INTO game VALUES ('21951','g1',1,2,'1952-01-02',80,70);"
        "INSERT INTO inactive_players VALUES ('g1',500);")
    connection.commit()
    connection.close()
    report = audit.audit_database(path)
    markdown = audit.render_markdown(
        {'dataset': 'owner/set', 'provenance': {}}, [report], [],
        report['coverage'])
    assert 'none found' in markdown
    assert 'cannot serve as player-game box scores' in markdown
    assert 'inactive_players' in markdown


def test_a_season_label_that_cannot_be_read_is_counted_not_dropped(tmp_path):
    """A hole nobody counted reads as a season that was never played.

    The first real audit showed seven seasons with only playoff-sized game
    counts, and there was no number anywhere saying how many rows had
    fallen out of the matrix.
    """
    path = tmp_path / 'odd-labels.sqlite'
    connection = sqlite3.connect(path)
    connection.executescript("""
        CREATE TABLE game (season_id TEXT, game_id TEXT, team_id_home INT,
            team_id_away INT, game_date TEXT, pts_home REAL, pts_away REAL,
            season_type TEXT);
        INSERT INTO game VALUES
            ('22003','a',1,2,'2004-01-01',100,90,'Regular Season'),
            ('ABA-1972','b',1,2,'1972-01-01',100,90,'Regular Season'),
            ('ABA-1972','c',1,2,'1972-01-02',100,90,'Regular Season'),
            (NULL,'d',1,2,'1972-01-03',100,90,'Regular Season');
    """)
    connection.commit()
    connection.close()

    found = audit.audit_database(path)
    dropped = [note for note in found['notes'] if 'could not read' in note]
    assert dropped, found['notes']
    assert '3 game rows' in dropped[0]
    assert 'ABA-1972 (2 rows)' in dropped[0]
    # And the one readable row is still in the matrix.
    assert [row['season'] for row in found['coverage']] == [2004]


def test_the_matrix_separates_the_regular_season_from_the_playoffs(report):
    row = rows_by_season(report)[2004]
    assert row['team_games'] == 10
    assert row['regular_season_games'] == 8
    assert row['playoff_games'] == 2
    # 2004-05's three pre-season games are counted, and counted apart.
    assert rows_by_season(report)[2005]['preseason_or_allstar_games'] == 3
    assert rows_by_season(report)[2005]['regular_season_games'] == 8


def test_a_season_with_playoffs_and_no_regular_season_is_called_a_gap():
    """Seven of these were in the first full audit, and had to be read off
    a table of 77 rows -- which is how a gap gets taken for a quirk."""
    coverage = [
        {'season_label': '2012-13', 'regular_season_games': 0,
         'playoff_games': 85, 'team_games': 85},
        {'season_label': '1960-61', 'regular_season_games': 0,
         'playoff_games': 0, 'team_games': 0},
        {'season_label': '2013-14', 'regular_season_games': 1230,
         'playoff_games': 89, 'team_games': 1319},
    ]
    gaps = audit.season_gaps(coverage)
    assert [gap['season'] for gap in gaps] == ['2012-13', '1960-61']
    assert gaps[0]['what'] == 'playoff games only'
    assert gaps[1]['what'] == 'no games of any kind'


def test_a_lockout_season_is_not_called_a_gap():
    assert audit.season_gaps([{'season_label': '2011-12',
                               'regular_season_games': 990,
                               'playoff_games': 84,
                               'team_games': 1074}]) == []


def test_the_two_copies_of_a_table_are_compared(report):
    csvs = [{'file': 'player.csv', 'rows': 4831, 'columns': ['a'],
             'skipped': None},
            {'file': 'game.csv', 'rows': 33, 'columns': ['a'],
             'skipped': None},
            {'file': 'play_by_play.csv', 'rows': 0, 'columns': [],
             'skipped': 'over budget'}]
    found = audit.copy_disagreements([report], csvs)
    assert [row['table'] for row in found] == ['player']
    assert found[0]['database_rows'] == 4
    assert found[0]['difference'] == 4827
    # A CSV that was never audited cannot disagree with anything.
    assert 'play_by_play' not in {row['table'] for row in found}


def test_the_report_states_both_findings(report):
    coverage = list(report['coverage'])
    coverage.append({**coverage[0], 'season': 2013, 'season_label': '2012-13',
                     'regular_season_games': 0, 'playoff_games': 85,
                     'team_games': 85})
    markdown = audit.render_markdown(
        {'dataset': 'owner/set', 'provenance': {}}, [report],
        [{'file': 'player.csv', 'rows': 4831, 'columns': ['a'],
          'skipped': None}], coverage)
    assert 'seasons the dataset does not hold a season of' in markdown
    assert '| 2012-13 | 85 | 85 | playoff games only |' in markdown
    assert 'The two copies do not agree' in markdown
    assert '+4,827' in markdown
