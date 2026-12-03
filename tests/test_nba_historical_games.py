"""The historical game extract: what it keeps, and what it refuses.

The fixture is shaped like the real `game` table — league `season_id`s, a
pre-season, an All-Star game, a playoff round, a game at the boundary our
own feed owns, an unplayed game with no score, and a drawn game, which an
NBA game cannot be. Every test drives the real functions, and `main()` is
driven end to end over a file on disk, because an NBA module has twice
reached main with a working body and a broken entry point.
"""

import gzip
import json
import sqlite3

import pytest

from src.nba import historical_games as extract


def build_dataset(path, rows=None):
    connection = sqlite3.connect(path)
    connection.execute(
        'CREATE TABLE game (season_id TEXT, season_type TEXT,'
        ' game_date TEXT, game_id TEXT, team_id_home INTEGER,'
        ' team_name_home TEXT, team_id_away INTEGER, team_name_away TEXT,'
        ' pts_home REAL, pts_away REAL)')
    default = [
        # Two ordinary 1949-50 games, out of date order on purpose.
        ('21949', 'Regular Season', '1950-01-05 00:00:00', '0024900010',
         1610612700, 'Chicago Stags', 1610612701, 'Boston Celtics',
         95.0, 88.0),
        ('21949', 'Regular Season', '1949-11-02 00:00:00', '0024900001',
         1610612701, 'Boston Celtics', 1610612700, 'Chicago Stags',
         80.0, 77.0),
        # A playoff game of the same season.
        ('41949', 'Playoffs', '1950-04-01 00:00:00', '0044900001',
         1610612701, 'Boston Celtics', 1610612700, 'Chicago Stags',
         101.0, 99.0),
        # Dropped: pre-season and All-Star.
        ('11949', 'Pre Season', '1949-10-01 00:00:00', '0014900001',
         1610612700, 'Chicago Stags', 1610612701, 'Boston Celtics',
         70.0, 60.0),
        ('31949', 'All Star', '1950-02-01 00:00:00', '0034900001',
         1610612700, 'Chicago Stags', 1610612701, 'Boston Celtics',
         120.0, 110.0),
        # Dropped: a season our own feed owns.
        ('22002', 'Regular Season', '2003-01-05 00:00:00', '0020200001',
         1610612737, 'Atlanta Hawks', 1610612738, 'Boston Celtics',
         99.0, 90.0),
        # Dropped: no score, which is what the source writes for a game
        # nobody played.
        ('21949', 'Regular Season', '1950-01-06 00:00:00', '0024900011',
         1610612700, 'Chicago Stags', 1610612701, 'Boston Celtics',
         None, None),
        # Dropped: no team.
        ('21949', 'Regular Season', '1950-01-07 00:00:00', '0024900012',
         None, '', 1610612701, 'Boston Celtics', 90.0, 85.0),
        # Dropped: a season label nothing can read.
        ('ABA-1972', 'Regular Season', '1972-01-07 00:00:00', 'aba-1',
         1610612700, 'Chicago Stags', 1610612701, 'Boston Celtics',
         90.0, 85.0),
    ]
    connection.executemany(
        'INSERT INTO game VALUES (?,?,?,?,?,?,?,?,?,?)',
        default if rows is None else rows)
    connection.commit()
    connection.close()
    return path


@pytest.fixture()
def dataset(tmp_path):
    return build_dataset(tmp_path / 'nba.sqlite')


@pytest.fixture()
def extracted(dataset):
    connection = extract.connect_readonly(dataset)
    try:
        return extract.read_games(connection)
    finally:
        connection.close()


# ------------------------------------------------------------- what is kept

def test_it_keeps_the_regular_season_and_the_playoffs(extracted):
    rows, _ = extracted
    assert [row['provider_game_id'] for row in rows] == [
        '0024900001', '0024900010', '0044900001']
    assert [row['season_type'] for row in rows] == [
        'regular', 'regular', 'postseason']


def test_the_rows_are_ordered_by_date_so_two_runs_agree(extracted):
    rows, _ = extracted
    dates = [row['game_date'] for row in rows]
    assert dates == sorted(dates)
    assert dates[0] == '1949-11-02'


def test_the_season_is_the_ending_year_and_carries_its_label(extracted):
    rows, _ = extracted
    assert {row['season'] for row in rows} == {1950}
    assert {row['season_label'] for row in rows} == {'1949-50'}


def test_the_date_is_a_date_not_a_timestamp(extracted):
    rows, _ = extracted
    assert all(len(row['game_date']) == 10 for row in rows)


def test_the_provider_ids_and_names_are_carried_unresolved(extracted):
    rows, _ = extracted
    first = rows[0]
    assert first['home_provider_team_id'] == 1610612701
    assert first['home_team_name'] == 'Boston Celtics'
    # Nothing here pretends to know which franchise of ours that is.
    assert 'team_key' not in first


def test_the_pre_season_and_the_all_star_game_are_dropped(extracted):
    rows, counts = extracted
    assert '0014900001' not in {row['provider_game_id'] for row in rows}
    assert '0034900001' not in {row['provider_game_id'] for row in rows}
    assert counts['dropped_phase'] == 2


def test_a_season_our_own_feed_owns_is_dropped(extracted):
    rows, counts = extracted
    assert max(row['season'] for row in rows) < extract.OUR_FIRST_SEASON
    assert counts['at_or_after_boundary'] == 1


def test_a_game_with_no_score_is_dropped_not_scored_zero(extracted):
    rows, counts = extracted
    assert counts['missing_score'] == 1
    assert all(row['home_points'] for row in rows)


def test_a_row_with_no_team_is_dropped_and_counted(extracted):
    _, counts = extracted
    assert counts['missing_team'] == 1


def test_an_unreadable_season_is_counted_not_dropped_in_silence(extracted):
    _, counts = extracted
    assert counts['unreadable_season'] == 1


def test_every_row_read_is_accounted_for(extracted):
    rows, counts = extracted
    assert counts['rows'] == 9
    accounted = counts['kept'] + sum(
        counts[key] for key in ('unreadable_season', 'dropped_phase',
                                'at_or_after_boundary', 'missing_score',
                                'missing_team'))
    assert accounted == counts['rows']
    assert counts['kept'] == len(rows)


def test_the_boundary_can_be_moved_for_a_measurement(dataset):
    connection = extract.connect_readonly(dataset)
    try:
        rows, _ = extract.read_games(connection, boundary=1950)
    finally:
        connection.close()
    assert rows == []


# ------------------------------------------------------------- the refusals

def test_an_empty_extract_is_refused():
    assert extract.check([], {'rows': 0}) == ['the extract is empty']


def test_a_drawn_game_is_refused_because_an_nba_game_cannot_be_drawn():
    rows = [{'season': 1950, 'provider_game_id': 'g1',
             'game_date': '1950-01-01', 'home_points': 90,
             'away_points': 90}]
    problems = extract.check(rows, {})
    assert any('level final score' in problem for problem in problems)
    assert any('g1' in problem for problem in problems)


def test_a_duplicate_provider_game_id_is_refused():
    row = {'season': 1950, 'provider_game_id': 'g1',
           'game_date': '1950-01-01', 'home_points': 90, 'away_points': 80}
    problems = extract.check([row, dict(row)], {})
    assert any('duplicate provider game ids' in p for p in problems)


def test_a_game_past_the_boundary_is_refused_even_if_it_got_this_far():
    rows = [{'season': 2003, 'provider_game_id': 'g1',
             'game_date': '2003-01-01', 'home_points': 90,
             'away_points': 80}]
    problems = extract.check(rows, {})
    assert any('second opinion' in problem for problem in problems)


def test_a_game_with_no_usable_date_is_refused():
    rows = [{'season': 1950, 'provider_game_id': 'g1', 'game_date': '',
             'home_points': 90, 'away_points': 80}]
    assert any('no usable date' in p for p in extract.check(rows, {}))


def test_a_sound_extract_has_no_problems(extracted):
    rows, counts = extracted
    assert extract.check(rows, counts) == []


# ------------------------------------------------------------- the teams out

def test_the_team_list_carries_every_name_and_the_span(extracted):
    rows, _ = extracted
    teams = extract.team_rows(rows)
    assert [team['provider_team_id'] for team in teams] == [1610612700,
                                                            1610612701]
    stags = teams[0]
    assert stags['names'] == 'Chicago Stags'
    assert (stags['first_season'], stags['last_season']) == (1950, 1950)
    assert stags['games'] == 3


def test_a_team_renamed_mid_history_keeps_both_names():
    rows = [
        {'season': 1950, 'home_provider_team_id': 1, 'home_team_name': 'Zephyrs',
         'away_provider_team_id': 2, 'away_team_name': 'Celtics'},
        {'season': 1965, 'home_provider_team_id': 1, 'home_team_name': 'Bulls',
         'away_provider_team_id': 2, 'away_team_name': 'Celtics'},
    ]
    teams = {team['provider_team_id']: team
             for team in extract.team_rows(rows)}
    assert teams[1]['names'] == 'Bulls | Zephyrs'
    assert (teams[1]['first_season'], teams[1]['last_season']) == (1950, 1965)


# ----------------------------------------------------------- what is written

def test_the_written_games_file_round_trips(tmp_path, extracted):
    rows, counts = extracted
    extract.write_extract(tmp_path, rows, counts)
    back = extract.read_extract(tmp_path / extract.GAMES_FILE)
    assert len(back) == len(rows)
    assert back[0]['provider_game_id'] == rows[0]['provider_game_id']
    # Numbers come back as numbers, so a reader cannot add two strings.
    assert back[0]['home_points'] == rows[0]['home_points']
    assert isinstance(back[0]['season'], int)


def test_the_same_data_produces_the_same_bytes(tmp_path, extracted):
    """gzip stamps an mtime by default, which would make every extract look
    like a change to the data.

    Comparing two writes is NOT enough on its own: two writes a moment
    apart carry the same stamp and the comparison passes while the stamp is
    still there. So the stamp itself is read out of the gzip header, where
    bytes 4-8 are MTIME, little-endian.
    """
    rows, counts = extracted
    first = tmp_path / 'a'
    second = tmp_path / 'b'
    extract.write_extract(first, rows, counts)
    extract.write_extract(second, rows, counts)
    written = (first / extract.GAMES_FILE).read_bytes()
    assert written == (second / extract.GAMES_FILE).read_bytes()
    assert int.from_bytes(written[4:8], 'little') == 0


def test_the_games_file_is_gzipped_csv_with_a_header(tmp_path, extracted):
    rows, counts = extracted
    extract.write_extract(tmp_path, rows, counts)
    with gzip.open(tmp_path / extract.GAMES_FILE, 'rt') as handle:
        header = handle.readline().strip()
    assert header == ','.join(extract.COLUMNS)


def test_the_provenance_records_the_licence_and_the_attribution(tmp_path,
                                                                extracted):
    rows, counts = extracted
    extract.write_extract(tmp_path, rows, counts, manifest={
        'dataset': 'wyattowalsh/basketball',
        'dataset_url': 'https://www.kaggle.com/datasets/wyattowalsh/basketball',
        'provenance': {'version': 238, 'license': 'CC BY-SA 4.0'}})
    record = json.loads((tmp_path / extract.PROVENANCE_FILE).read_text())
    assert record['dataset_version'] == 238
    assert record['license'] == 'CC BY-SA 4.0'
    assert 'Wyatt Walsh' in record['attribution']
    assert 'CC BY-SA 4.0' in record['attribution']
    assert record['boundary'] == extract.OUR_FIRST_SEASON
    assert record['games'] == 3
    assert record['seasons'] == [1950, 1950]
    assert record['by_season_type'] == {'regular': 2, 'postseason': 1,
                                        'play-in': 0}


def test_the_provenance_reports_what_was_not_kept(tmp_path, extracted):
    rows, counts = extracted
    record = extract.write_extract(tmp_path, rows, counts)
    assert record['rows_read'] == 9
    assert record['rows_not_kept']['at_or_after_boundary'] == 1
    assert record['rows_not_kept']['dropped_phase'] == 2
    assert record['rows_not_kept']['unreadable_season'] == 1


def test_the_teams_file_is_plain_csv(tmp_path, extracted):
    rows, counts = extracted
    extract.write_extract(tmp_path, rows, counts)
    text = (tmp_path / extract.TEAMS_FILE).read_text()
    assert text.splitlines()[0] == ('provider_team_id,names,first_season,'
                                    'last_season,games')
    assert 'Chicago Stags' in text


# ------------------------------------------------------------------- main()

def test_main_extracts_and_writes_everything(tmp_path, capsys):
    raw = tmp_path / 'nba.sqlite'
    build_dataset(raw)
    out = tmp_path / 'out'
    code = extract.main(['--source', str(raw), '--out', str(out),
                         '--manifest', str(tmp_path / 'absent.json')])
    assert code == 0
    assert (out / extract.GAMES_FILE).exists()
    assert (out / extract.TEAMS_FILE).exists()
    assert (out / extract.PROVENANCE_FILE).exists()
    printed = capsys.readouterr().out
    assert 'Extracted 3 games' in printed
    assert 'not kept, at or after boundary: 1' in printed


def test_main_refuses_a_missing_dataset(tmp_path, capsys):
    assert extract.main(['--source', str(tmp_path / 'nope.sqlite')]) == 2
    assert '::error::' in capsys.readouterr().out


def test_main_writes_nothing_when_the_extract_is_refused(tmp_path, capsys):
    raw = tmp_path / 'drawn.sqlite'
    build_dataset(raw, rows=[
        ('21949', 'Regular Season', '1950-01-05 00:00:00', 'g1',
         1, 'A', 2, 'B', 90.0, 90.0)])
    out = tmp_path / 'out'
    code = extract.main(['--source', str(raw), '--out', str(out)])
    assert code == 1
    assert not out.exists()
    assert 'level final score' in capsys.readouterr().out


def test_main_refuses_a_dataset_without_the_columns(tmp_path, capsys):
    raw = tmp_path / 'thin.sqlite'
    connection = sqlite3.connect(raw)
    connection.execute('CREATE TABLE game (game_id TEXT)')
    connection.commit()
    connection.close()
    assert extract.main(['--source', str(raw),
                         '--out', str(tmp_path / 'out')]) == 1
    assert 'does not have the columns' in capsys.readouterr().out


def test_season_shape_counts_clubs_and_phases_from_the_games(tmp_path):
    """The gate's expectations come from here, so a count that is off by
    one is an export the gate would wrongly refuse or wrongly pass."""
    rows = [
        {'season': 1950, 'season_label': '1949-50', 'season_type': 'regular', 'game_date': '1950-01-01',
         'provider_game_id': 'g1', 'home_provider_team_id': 1,
         'home_team_name': 'A', 'away_provider_team_id': 2,
         'away_team_name': 'B', 'home_points': 90, 'away_points': 80},
        {'season': 1950, 'season_label': '1949-50', 'season_type': 'regular', 'game_date': '1950-01-02',
         'provider_game_id': 'g2', 'home_provider_team_id': 3,
         'home_team_name': 'C', 'away_provider_team_id': 2,
         'away_team_name': 'B', 'home_points': 70, 'away_points': 80},
        {'season': 1950, 'season_label': '1949-50', 'season_type': 'postseason',
         'game_date': '1950-04-02', 'provider_game_id': 'g3',
         'home_provider_team_id': 1, 'home_team_name': 'A',
         'away_provider_team_id': 2, 'away_team_name': 'B',
         'home_points': 99, 'away_points': 80},
        {'season': 1951, 'season_label': '1950-51', 'season_type': 'postseason',
         'game_date': '1951-04-02', 'provider_game_id': 'g4',
         'home_provider_team_id': 1, 'home_team_name': 'A',
         'away_provider_team_id': 3, 'away_team_name': 'C',
         'home_points': 99, 'away_points': 80},
    ]
    extract.write_extract(tmp_path, rows, {'rows': 4, 'kept': 4})
    shape = extract.season_shape(tmp_path / extract.GAMES_FILE)
    assert shape == {
        1950: {'clubs': 3, 'games': 3, 'regular': 2, 'postseason': 1},
        # A season the source holds only the playoffs for. The page says so
        # out loud, and it can only do that if this is counted apart.
        1951: {'clubs': 2, 'games': 1, 'regular': 0, 'postseason': 1},
    }
