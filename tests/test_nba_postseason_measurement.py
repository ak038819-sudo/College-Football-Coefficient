"""Measuring the postseason without changing anything.

Austin ruled on 2026-12-06: measure first, change nothing. The property
this file defends is the second half of that. `scripts/measure_nba_
postseason_impact.py` opens the archive read-only and folds its estimated
playoff grades into a replay held in memory, and NOTHING IT DOES REACHES
A TABLE. The read-only connection is proved by exercising it, not by
reading the flag that asks for it.

Every quantity is pinned to a literal worked out by hand. Each test was
checked against the mutation that breaks it.
"""

import json
import sqlite3

import pytest

from src.nba import identity, player_elo, player_impact, store
from scripts import measure_nba_postseason_impact as measure
from tests.test_nba_player_impact import PLAYER, HOME, AWAY, config, line

REGULAR_GAME, PLAYOFF_GAME = '401900001', '401900002'


def archive(tmp_path, *, season=2004, grades=()):
    """One season with a regular game and a playoff game, and boxes for both.

    `grades` are measured `player_net_points` rows to store, so a season
    can be made to look like one the feed covers.
    """
    connection = store.connect(tmp_path / 'nba.db')
    for key, team_id, name in ((HOME, 1, 'Home Club'), (AWAY, 2, 'Away Club')):
        connection.execute(
            'INSERT INTO team (team_key, team_id, name) VALUES (?, ?, ?)',
            (key, team_id, name))
    connection.execute(
        'INSERT INTO person (person_key, athlete_id, full_name,'
        ' display_name) VALUES (?, ?, ?, ?)', (PLAYER, 1966, 'A Player',
                                               'A Player'))
    row = line(season=season)
    box = player_impact.BOX_COLUMNS
    for provider, stage, date in ((REGULAR_GAME, 'regular', f'{season}-01-20'),
                                  (PLAYOFF_GAME, 'postseason',
                                   f'{season}-05-20')):
        game = identity.game_key(provider)
        connection.execute(
            'INSERT INTO game (game_key, provider_id, season, season_label,'
            ' season_type, game_date, tipoff_utc, home_team_key,'
            ' away_team_key, home_team_id, away_team_id, home_points,'
            ' away_points, completed, rateable) VALUES (?, ?, ?, ?, ?, ?, ?,'
            ' ?, ?, 1, 2, 112, 104, 1, 1)',
            (game, provider, season, f'{season - 1}-{season % 100:02d}',
             stage, date, f'{date}T23:00Z', HOME, AWAY))
        columns = (('person_key', 'game_key', 'season', 'season_type',
                    'game_date', 'team_key', 'opponent_key', 'home_away',
                    'played', 'started', 'minutes', 'plus_minus') + box)
        values = ((PLAYER, game, season, stage, date, HOME, AWAY, 'home',
                   1, 1, row['minutes'], row['plus_minus'])
                  + tuple(row[column] for column in box))
        connection.execute(
            'INSERT INTO person_game (%s) VALUES (%s)'
            % (', '.join(columns), ', '.join('?' * len(columns))), values)
        for team, foe, side in ((HOME, AWAY, 'own'), (AWAY, HOME, 'foe')):
            connection.execute(
                'INSERT INTO team_game_box (game_key, team_key,'
                ' opponent_key, season, season_type, game_date,'
                ' field_goals_attempted, offensive_rebounds,'
                ' possession_turnovers, total_turnovers, turnovers,'
                ' free_throws_attempted) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?,'
                ' ?, ?, ?)',
                (game, team, foe, season, stage, date,
                 row[f'{side}_field_goals_attempted'],
                 row[f'{side}_offensive_rebounds'],
                 row[f'{side}_possession_turnovers'],
                 row[f'{side}_total_turnovers'], row[f'{side}_turnovers'],
                 row[f'{side}_free_throws_attempted']))
    for grade in grades:
        connection.execute(
            'INSERT INTO player_net_points (person_key, game_key, season,'
            ' team_key, source_player_id, source_game_id, source_team_id,'
            ' home, started, played, seconds_played, offense_net_points,'
            ' defense_net_points, offense_team_possessions,'
            ' defense_team_possessions, resolved_by, evidence)'
            ' VALUES (?, ?, ?, ?, ?, ?, ?, 1, 1, 1, 2160, ?, ?, ?, ?, ?, ?)',
            (PLAYER, identity.game_key(grade['game']), season, HOME,
             '1966', '1', '1', grade['offense'], grade['defense'],
             grade['own_possessions'], grade['foe_possessions'],
             'the feed', player_impact.MEASURED))
    connection.commit()
    return connection


# --- the stage the estimator reads ---------------------------------------


def test_the_estimator_reads_the_regular_season_unless_it_is_asked_otherwise():
    """The published layer's behaviour is the default, not a decision."""
    import inspect
    signature = inspect.signature(player_impact.appearances)
    assert signature.parameters['season_type'].default == 'regular'
    assert player_impact.REGULAR == 'regular'
    assert player_impact.POSTSEASON == 'postseason'


def test_asking_for_the_postseason_returns_the_playoff_game_and_only_that(tmp_path):
    connection = archive(tmp_path)
    regular = player_impact.appearances(connection, 2004)
    playoff = player_impact.appearances(connection, 2004,
                                        season_type='postseason')
    assert [row['game_key'] for row in regular] == [
        identity.game_key(REGULAR_GAME)]
    assert [row['game_key'] for row in playoff] == [
        identity.game_key(PLAYOFF_GAME)]


def test_a_measured_season_estimates_nothing_until_a_model_is_named(tmp_path):
    """evidence_for refuses, because the published layer must never
    estimate over a measurement. The override is how a check is possible."""
    connection = archive(tmp_path, season=2020)
    settings = config()
    rows, evidence = player_impact.estimate_season(
        connection, 2020, settings, season_type='postseason')
    assert rows == [] and evidence is None
    rows, evidence = player_impact.estimate_season(
        connection, 2020, settings, season_type='postseason',
        evidence=player_impact.ESTIMATED_WITH_PLUS_MINUS)
    assert evidence == player_impact.ESTIMATED_WITH_PLUS_MINUS
    assert [row['game_key'] for row in rows] == [
        identity.game_key(PLAYOFF_GAME)]
    # offence = 2.0 + 0.5 x 24 points per 36 = 14.0 per 100, and the row
    # carries net points, so the rate times the possessions it was taken on.
    assert round(100.0 * rows[0]['offense_net_points']
                 / rows[0]['offense_team_possessions'], 9) == 14.0


# --- the read-only guarantee ---------------------------------------------


def test_the_connection_refuses_a_write_when_exercised(tmp_path):
    """Not "nothing changed afterwards", which passes under mode=rw too."""
    archive(tmp_path).close()
    connection = measure.open_read_only(tmp_path / 'nba.db')
    assert connection.execute('SELECT COUNT(*) FROM game').fetchone()[0] == 2
    with pytest.raises(sqlite3.OperationalError) as caught:
        connection.execute("DELETE FROM game")
    assert 'readonly' in str(caught.value).lower()


# --- pairing an estimate against the measurement -------------------------


def grade(person, game, offense, defense, possessions=100.0):
    return dict(person_key=person, game_key=game,
                offense_net_points=offense, defense_net_points=defense,
                offense_team_possessions=possessions,
                defense_team_possessions=possessions)


def test_only_the_appearances_both_sides_hold_are_paired():
    estimated = [grade('a', 'g1', 5.0, 1.0), grade('b', 'g1', 2.0, 2.0),
                 grade('a', 'g2', 4.0, 0.0)]
    measured = [grade('a', 'g1', 6.0, 2.0), grade('a', 'g2', 3.0, 1.0)]
    pairs = measure.paired(estimated, measured)
    # b is in the estimate and not in the measurement, so he is not a pair.
    assert len(pairs) == 2
    # 5.0 net points on 100 possessions is 5.0 per 100.
    assert pairs[0] == ((5.0, 1.0), (6.0, 2.0))


def test_accuracy_reports_each_side_on_its_own():
    pairs = [((1.0, 9.0), (2.0, 1.0)), ((2.0, 8.0), (4.0, 2.0)),
             ((3.0, 7.0), (6.0, 3.0))]
    out = measure.accuracy(pairs)
    assert out['appearances'] == 3
    # Offence doubles exactly: a perfect correlation and an RMSE that is
    # the root mean of 1, 4 and 9 -- 2.160247.
    assert out['offense_correlation'] == 1.0
    assert out['offense_rmse_per_100'] == round((14 / 3) ** 0.5, 6)
    # Defence runs the other way.
    assert out['defense_correlation'] == -1.0


def test_an_empty_comparison_is_no_number_rather_than_a_zero():
    out = measure.accuracy([])
    assert out['appearances'] == 0
    assert out['offense_correlation'] is None
    assert out['offense_rmse_per_100'] is None


# --- folding the estimate into a replay ----------------------------------


def test_a_grade_with_no_scheduled_playoff_game_is_not_placed_in_the_walk(tmp_path):
    connection = archive(tmp_path)
    rows = [dict(game_key=identity.game_key(PLAYOFF_GAME), person_key=PLAYER),
            dict(game_key='nba:game:nowhere', person_key=PLAYER)]
    placed = measure.dated(connection, 2004, rows)
    assert len(placed) == 1
    assert placed[0]['game_date'] == '2004-05-20'
    assert placed[0]['tipoff_utc'] == '2004-05-20T23:00Z'


def test_the_order_is_date_then_tipoff_then_game_then_person():
    rows = [dict(game_date='2004-05-21', tipoff_utc=None, game_key='b',
                 person_key='p'),
            dict(game_date='2004-05-20', tipoff_utc='2004-05-20T23:00Z',
                 game_key='a', person_key='q'),
            dict(game_date='2004-05-20', tipoff_utc='2004-05-20T23:00Z',
                 game_key='a', person_key='p')]
    assert [row['person_key'] for row in sorted(rows, key=measure.order)] == [
        'p', 'q', 'p']


def test_the_extra_rows_move_the_rating_and_without_them_nothing_moves(tmp_path):
    """Two walks over the same archive, and the difference is the point."""
    offense = dict(game=REGULAR_GAME, offense=4.0, defense=1.0,
                   own_possessions=100.0, foe_possessions=100.0)
    archive(tmp_path, grades=[offense]).close()
    connection = measure.open_read_only(tmp_path / 'nba.db')
    settings = dict(player_elo.model_config(), first_season=2004)
    published = measure.walk(connection, settings)
    assert published[PLAYER] is not None
    # A second appearance with the SAME two grades cannot move a weighted
    # average of those grades, so the walk is only exercised by a different one.
    same = measure.walk(connection, settings, extra={2004: [dict(
        person_key=PLAYER, game_key=identity.game_key(PLAYOFF_GAME),
        season=2004, game_date='2004-05-20', tipoff_utc='2004-05-20T23:00Z',
        played=1, offense_net_points=4.0, defense_net_points=1.0,
        offense_team_possessions=100.0, defense_team_possessions=100.0)]})
    assert round(same[PLAYER], 9) == round(published[PLAYER], 9)
    worse = measure.walk(connection, settings, extra={2004: [dict(
        person_key=PLAYER, game_key=identity.game_key(PLAYOFF_GAME),
        season=2004, game_date='2004-05-20', tipoff_utc='2004-05-20T23:00Z',
        played=1, offense_net_points=-20.0, defense_net_points=-20.0,
        offense_team_possessions=100.0, defense_team_possessions=100.0)]})
    assert worse[PLAYER] < published[PLAYER]


def test_movement_reports_the_distance_in_elo_and_who_moved_most():
    published = {'a': 1.0, 'b': 2.0, 'c': None}
    widened = {'a': 1.2, 'b': 2.0, 'c': 3.0}
    movers, shift = measure.movement(published, widened,
                                     {'a': 'Ann', 'b': 'Bo'}, scale=25.0)
    # c has no published rating, so there is no distance to report.
    assert shift['careers_compared'] == 2
    assert shift['careers_unmoved'] == 1
    # 0.2 impact at 25 Elo an impact point is 5 Elo.
    assert movers[0] == dict(person_key='a', player='Ann',
                             published_elo=1525.0, widened_elo=1530.0,
                             elo_change=5.0, absolute_elo_change=5.0)
    assert shift['largest_absolute_elo_change'] == 5.0
    assert shift['median_absolute_elo_change'] == 2.5


# --- the whole script ----------------------------------------------------


def test_main_runs_end_to_end_and_leaves_the_archive_byte_for_byte(tmp_path):
    """A module nothing else calls still needs one test that calls it."""
    import hashlib

    database = tmp_path / 'nba.db'
    archive(tmp_path, grades=[dict(game=REGULAR_GAME, offense=4.0,
                                   defense=1.0, own_possessions=100.0,
                                   foe_possessions=100.0)]).close()
    before = hashlib.sha256(database.read_bytes()).hexdigest()
    out = tmp_path / 'report'
    summary = measure.main(['--db', str(database), '--output', str(out)])
    assert hashlib.sha256(database.read_bytes()).hexdigest() == before

    assert summary['stored_nothing'] is True
    assert summary['estimated_seasons'] == [2004]
    # One playoff appearance, by one man, in one game.
    assert summary['appearances_added'] == 1
    assert summary['games_added'] == 1
    rows = (out / 'coverage.csv').read_text().splitlines()
    assert rows[0].startswith('season,evidence,estimated_appearances')
    assert rows[1].startswith('2004,estimated-box,1,1,1,0')
    # No measured postseason anywhere in this archive, so there is nothing
    # to validate the estimate against and the file is empty, not wrong.
    assert (out / 'validation.csv').read_text() == ''
    assert json.loads((out / 'summary.json').read_text()) == summary


# --- checking the estimate against ESPN's own playoff grades -------------

HOME_NBA, AWAY_NBA = '1610612737', '1610612738'


def archive_rows(season, *, stage='playoffs', offense=6.0, defense=2.0):
    """The two archive files' rows, in the shape `net_points.read` returns."""
    games = [dict(game_id='0042000101', game_type=stage,
                  game_date=f'{season}-05-20', home_team_id=HOME_NBA,
                  away_team_id=AWAY_NBA),
             dict(game_id='0022000101', game_type='regular_season',
                  game_date=f'{season}-01-20', home_team_id=HOME_NBA,
                  away_team_id=AWAY_NBA)]
    grades = [dict(game_id='0042000101', player_id='1966',
                   team_id=HOME_NBA, home=True, starter=True, played=True,
                   seconds_played=2160, o_net_pts=offense,
                   d_net_pts=defense, o_team_poss=100.0, d_team_poss=100.0)]
    return games, grades


def test_the_import_cannot_reach_another_stage_by_accident():
    """The default is the regular season, and the import passes nothing."""
    import inspect
    from src.nba import net_points
    signature = inspect.signature(net_points.crosswalk_games)
    assert signature.parameters['stage'].default == 'regular_season'
    assert net_points.PLAYOFFS == 'playoffs'
    source = inspect.getsource(net_points.ingest_season)
    assert 'stage=' not in source


def test_our_people_reuses_the_import_s_own_resolution(tmp_path):
    archive(tmp_path, season=2020,
            grades=[dict(game=REGULAR_GAME, offense=4.0, defense=1.0,
                         own_possessions=100.0,
                         foe_possessions=100.0)]).close()
    connection = measure.open_read_only(tmp_path / 'nba.db')
    assert measure.our_people(connection, 2020) == {
        '1966': (PLAYER, 'the feed')}
    # Another season's import says nothing about this one.
    assert measure.our_people(connection, 2019) == {}


def test_espn_s_playoff_grades_come_back_on_our_ids(tmp_path):
    archive(tmp_path, season=2020,
            grades=[dict(game=REGULAR_GAME, offense=4.0, defense=1.0,
                         own_possessions=100.0,
                         foe_possessions=100.0)]).close()
    connection = measure.open_read_only(tmp_path / 'nba.db')
    games, grades = archive_rows(2020)
    rows, notes = measure.espn_playoff_grades(connection, 2020, games, grades)
    assert len(rows) == 1
    assert rows[0]['person_key'] == PLAYER
    assert rows[0]['game_key'] == identity.game_key(PLAYOFF_GAME)
    # 6.0 net points on 100 possessions is 6.0 per 100, which is what the
    # estimate has to reproduce.
    assert rows[0]['offense_net_points'] == 6.0
    assert notes['unresolved_games'] == 0


def test_a_regular_season_row_is_not_taken_for_a_playoff_grade(tmp_path):
    archive(tmp_path, season=2020).close()
    connection = measure.open_read_only(tmp_path / 'nba.db')
    games, grades = archive_rows(2020, stage='regular_season')
    rows, _ = measure.espn_playoff_grades(connection, 2020, games, grades)
    assert rows == []


def test_validation_scores_both_stages_against_what_measures_them(tmp_path):
    archive(tmp_path, season=2020,
            grades=[dict(game=REGULAR_GAME, offense=4.0, defense=1.0,
                         own_possessions=100.0,
                         foe_possessions=100.0)]).close()
    connection = measure.open_read_only(tmp_path / 'nba.db')
    rows = measure.validation(
        connection, config(), [2020],
        archive=lambda season, root: archive_rows(season))
    stages = {(row['stage'], row['model']): row for row in rows}
    # One appearance a stage, so a correlation needs two points and is
    # None, while the RMSE is the distance to that one grade. The estimate
    # is 2.0 + 0.5 x 24 points per 36 = 14.0 against a measured 6.0.
    playoff = stages['postseason', 'estimated-box-and-plus-minus']
    assert playoff['appearances'] == 1
    assert playoff['offense_rmse_per_100'] == 8.0
    assert playoff['offense_correlation'] is None
    # And the regular season of the same year is the control.
    assert ('regular_season',
            'estimated-box-and-plus-minus') in stages
    assert stages['regular_season',
                  'estimated-box-and-plus-minus']['appearances'] == 1


def test_an_unreadable_archive_is_reported_and_does_not_stop_the_run(tmp_path):
    archive(tmp_path, season=2020).close()
    connection = measure.open_read_only(tmp_path / 'nba.db')

    def broken(season, root):
        raise OSError('no such season in the bucket')

    rows = measure.validation(connection, config(), [2020], archive=broken)
    assert len(rows) == 1
    assert rows[0]['appearances'] == 0
    assert 'no such season in the bucket' in rows[0]['note']


def test_a_playoff_row_that_is_not_a_grade_is_not_counted_as_one(tmp_path):
    """A did-not-play and a side with no possessions are not evidence."""
    archive(tmp_path, season=2020,
            grades=[dict(game=REGULAR_GAME, offense=4.0, defense=1.0,
                         own_possessions=100.0,
                         foe_possessions=100.0)]).close()
    connection = measure.open_read_only(tmp_path / 'nba.db')
    games, grades = archive_rows(2020)
    benched = [dict(grades[0], played=False)]
    rows, notes = measure.espn_playoff_grades(connection, 2020, games,
                                              benched)
    assert rows == []
    assert notes['ungradeable'] == 1
    empty = [dict(grades[0], o_team_poss=0.0)]
    rows, notes = measure.espn_playoff_grades(connection, 2020, games, empty)
    assert rows == []
    assert notes['ungradeable'] == 1
