"""What a shot was worth, measured from the plays.

Austin's call of 2026-12-09 is that ESPN's play-by-play may go into our
ratings and nowhere else, so the layer above the plays has to be a
measurement of ours. These tests drive the real module against a real
database, and each judgement call in it is pinned by exactly one of them.
"""
from __future__ import annotations

import json
import sqlite3

import pytest

from src.ncaambb import shot_value
from src.ncaambb.store import SCHEMA_SQL, SCHEMA_VERSION

HOME = 'ncaambb:cbbd:team:342'
AWAY = 'ncaambb:cbbd:team:8'
GAME = 'ncaambb:cbbd:game:209753'


@pytest.fixture()
def database(tmp_path):
    connection = sqlite3.connect(tmp_path / 'cbb.db')
    connection.row_factory = sqlite3.Row
    connection.executescript(SCHEMA_SQL.read_text(encoding='utf-8'))
    connection.execute('INSERT INTO schema_version (version) VALUES (?)',
                       (SCHEMA_VERSION,))
    for key, provider_id in ((HOME, 342), (AWAY, 8)):
        connection.execute(
            'INSERT INTO team (team_key, provider_id, school) VALUES'
            ' (?, ?, ?)', (key, provider_id, f'School {provider_id}'))
    connection.execute(
        'INSERT INTO game (game_key, provider_id, season, season_label,'
        ' season_type, status, start_date, start_date_utc, playing_date,'
        ' home_team_key, away_team_key, rateable, division_one, exclusions)'
        ' VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)',
        (GAME, 209753, 2027, '2026-27', 'regular', 'final',
         '2025-11-04T01:00:00.000Z', '2025-11-04', '2025-11-03', HOME, AWAY,
         1, 1, '[]'))
    connection.commit()
    return connection


def set_final(connection, home, away, game=GAME):
    connection.execute('UPDATE game SET home_points = ?, away_points = ?'
                       ' WHERE game_key = ?', (home, away, game))
    connection.commit()


def add_shots(connection, *, count, attempted, made, x, y, team=HOME,
              game=GAME, start=1, shooting=1, espn_team_id=2305):
    for index in range(count):
        connection.execute(
            'INSERT INTO game_play (game_key, sequence, period,'
            ' clock_seconds, team_key, espn_team_id, athlete_ids, type_id,'
            ' type_name, scoring, shooting, score_value, points_attempted,'
            ' home_score, away_score, shot_x, shot_y) VALUES'
            ' (?, ?, 1, 600, ?, ?, ?, 92, ?, ?, ?, ?, ?, 0, 0, ?, ?)',
            (game, start + index, team, espn_team_id, '[7]',
             'JumpShot', 1 if made else 0, shooting,
             attempted if made else 0, attempted, x, y))
    connection.commit()


class TestTheGeometryIsCheckedNotAssumed:
    def test_a_shot_at_the_rim_is_a_couple_of_feet_out(self):
        assert shot_value.distance_feet(25, 7) == pytest.approx(1.75)

    def test_the_far_end_is_mirrored_rather_than_read_as_a_heave(self):
        """Both ends of the court send coordinates; a shot at the far rim is
        a layup there, not an 88-foot attempt."""
        assert shot_value.distance_feet(25, 87) == pytest.approx(1.75)

    def test_no_location_is_no_distance_and_never_zero(self):
        assert shot_value.distance_feet(None, 7) is None
        assert shot_value.distance_feet(25, None) is None

    def test_a_free_throw_is_its_own_band_and_not_a_distance(self):
        assert shot_value.band_of(1, None) == shot_value.FREE_THROW_BAND
        assert shot_value.band_of(1, 15.0) == shot_value.FREE_THROW_BAND, (
            'a free throw carries ESPN\'s placeholder, so any distance on '
            'one is meaningless')

    def test_the_check_holds_when_threes_come_from_further_out(self):
        rows = ([{'attempted': 2, 'distance': 5.0}] * 10
                + [{'attempted': 3, 'distance': 24.0}] * 10)
        checked = shot_value.geometry_check(rows)
        assert checked['holds'] is True
        assert checked['median_two_feet'] == 5.0
        assert checked['median_three_feet'] == 24.0
        assert checked['threes_are_further'] is True

    def test_the_check_fails_when_a_three_is_nearer_than_a_two(self):
        rows = ([{'attempted': 2, 'distance': 24.0}] * 10
                + [{'attempted': 3, 'distance': 5.0}] * 10)
        checked = shot_value.geometry_check(rows)
        assert checked['holds'] is False, (
            'if a three is nearer the rim than a two, the coordinate is not '
            'what this module thinks it is')
        assert checked['threes_are_further'] is False

    def test_the_check_fails_when_shots_land_off_the_court(self):
        rows = ([{'attempted': 2, 'distance': 5.0}] * 10
                + [{'attempted': 3, 'distance': 300.0}] * 10)
        assert shot_value.geometry_check(rows)['holds'] is False

    def test_a_failed_check_makes_the_run_fail(self, database, tmp_path):
        add_shots(database, count=1, attempted=3, made=True, x=25, y=7)
        add_shots(database, count=1, attempted=2, made=True, x=25, y=50,
                  start=2)
        set_final(database, 5, 0)
        database.commit()
        code = shot_value.main(['--db', str(tmp_path / 'cbb.db')])
        assert code == 1, (
            'a rating computed off a grid that failed its own check is worse '
            'than no rating')


class TestTheRatesAreMeasured:
    def test_a_band_with_enough_shots_gets_its_own_rate(self, database):
        add_shots(database, count=shot_value.MIN_ATTEMPTS, attempted=2,
                  made=True, x=25, y=7)
        add_shots(database, count=shot_value.MIN_ATTEMPTS, attempted=2,
                  made=False, x=25, y=7, start=1000)
        model = shot_value.fit(shot_value.shots(database))
        assert model['rates'][(2, '0-4 ft')] == pytest.approx(0.5)
        assert model['attempts'][(2, '0-4 ft')] == 2 * shot_value.MIN_ATTEMPTS
        assert (2, '0-4 ft') not in model['borrowed_bands']

    def test_a_band_with_too_few_shots_borrows_the_pooled_rate(self,
                                                               database):
        add_shots(database, count=shot_value.MIN_ATTEMPTS, attempted=2,
                  made=True, x=25, y=7)
        add_shots(database, count=1, attempted=2, made=False, x=25, y=20,
                  start=1000)
        model = shot_value.fit(shot_value.shots(database))
        assert (2, '10-16 ft') in model['borrowed_bands']
        assert model['rates'][(2, '10-16 ft')] == pytest.approx(
            shot_value.MIN_ATTEMPTS / (shot_value.MIN_ATTEMPTS + 1)), (
            'one miss from fifteen feet is not a made share, so the band '
            'has to borrow rather than publish a rate of zero')

    def test_a_miss_carrying_espns_score_value_is_still_a_miss(self,
                                                                database):
        """ESPN's `scoreValue` is the value of the shot ATTEMPTED and it is
        sent on a miss too. Reading it as points scored made every one of
        9,862 real shots a make and every band 100% (run 48331750965)."""
        add_shots(database, count=1, attempted=3, made=False, x=25, y=30)
        database.execute('UPDATE game_play SET score_value = 3')
        database.commit()
        assert shot_value.shots(database)[0]['made'] is False, (
            'a shot is made when the SCORE CHANGED, not when the feed said '
            'what the shot was worth')

    def test_a_shooting_play_with_no_point_value_is_unusable_not_zero(
            self, database):
        add_shots(database, count=1, attempted=2, made=True, x=25, y=7)
        database.execute('UPDATE game_play SET points_attempted = NULL')
        database.commit()
        rows = shot_value.shots(database)
        assert rows[0]['attempted'] is None
        assert rows[0]['band'] == 'no point value'
        assert shot_value.fit(rows)['shots_fitted'] == 0, (
            'a shot with no point value cannot be valued, and counting it as '
            'a miss would hold every rate down')


class TestWhatASidesShotsWereWorth:
    def test_a_side_that_shot_well_is_over_its_expectation(self, database):
        add_shots(database, count=shot_value.MIN_ATTEMPTS, attempted=2,
                  made=True, x=25, y=7)
        add_shots(database, count=shot_value.MIN_ATTEMPTS, attempted=2,
                  made=False, x=25, y=7, team=AWAY, espn_team_id=44,
                  start=1000)
        measured = shot_value.summarize(database)
        sides = {row['side']: row for row in measured['games']}
        assert sides[HOME]['over_expectation'] > 0
        assert sides[AWAY]['over_expectation'] < 0
        assert sides[HOME]['points'] == 2 * shot_value.MIN_ATTEMPTS
        assert sides[AWAY]['points'] == 0
        assert sum(row['over_expectation']
                   for row in measured['games']) == pytest.approx(0, abs=1e-6)

    def test_an_unresolved_side_is_its_own_row_not_a_shared_bucket(
            self, database):
        add_shots(database, count=2, attempted=2, made=True, x=25, y=7,
                  team=None, espn_team_id=99)
        measured = shot_value.summarize(database)
        assert [row['side'] for row in measured['games']] == ['espn:99'], (
            'a side the archive does not carry has to stay visible')

    def test_an_unusable_shot_is_counted_as_unusable_not_valued_at_zero(
            self, database):
        add_shots(database, count=1, attempted=2, made=True, x=25, y=7)
        add_shots(database, count=1, attempted=2, made=True, x=25, y=7,
                  start=5)
        database.execute('UPDATE game_play SET points_attempted = NULL'
                         ' WHERE sequence = 5')
        database.commit()
        side = shot_value.summarize(database)['games'][0]
        assert side['shots'] == 2
        assert side['unusable'] == 1, (
            'a shot that cannot be valued has to be counted as such; '
            'valuing it at nothing makes a side look worse than it shot')
        assert side['points'] == 2

    def test_a_located_shot_is_counted_as_located(self, database):
        add_shots(database, count=1, attempted=2, made=True, x=25, y=7)
        add_shots(database, count=1, attempted=1, made=True, x=None, y=None,
                  start=5)
        side = shot_value.summarize(database)['games'][0]
        assert side['shots'] == 2
        assert side['located'] == 1


class TestItIsCorroboratedAgainstTheArchivesOwnScores:
    """Every point in basketball comes from a shot or a free throw, so the
    points this layer attributes to a side have to add up to the score the
    archive already holds. They did not, and that is how `score_value` being
    read as points scored was caught on a real run."""

    def test_attributed_points_matching_the_archive_is_said_plainly(
            self, database):
        add_shots(database, count=10, attempted=2, made=True, x=25, y=7)
        add_shots(database, count=5, attempted=3, made=True, x=25, y=30,
                  team=AWAY, espn_team_id=44, start=100)
        set_final(database, 20, 15)
        measured = shot_value.summarize(database)
        assert measured['scores']['sides_checked'] == 2
        assert measured['scores']['sides_matching'] == 2
        assert measured['scores']['holds'] is True
        assert "agrees with the archive's own scores" in shot_value.render(
            measured)

    def test_a_disagreement_is_named_with_the_game_and_the_gap(self,
                                                               database):
        add_shots(database, count=10, attempted=2, made=True, x=25, y=7)
        set_final(database, 44, 0)
        measured = shot_value.summarize(database)
        assert measured['scores']['holds'] is False
        assert measured['scores']['worst']['difference'] == -24
        text = shot_value.render(measured)
        assert 'IT DISAGREES' in text
        assert GAME in text, (
            'a disagreement nobody can look up is not a finding')

    def test_a_side_the_archive_does_not_carry_is_not_checked(self,
                                                              database):
        """The unresolved side itself is never checked -- it has no score in
        the archive to check it against, and guessing one would invent
        agreement. The two sides the archive DOES carry are checked, and here
        they hold nothing, which is the honest reading: the plays of this
        game named a team we do not know and neither of ours was credited."""
        add_shots(database, count=10, attempted=2, made=True, x=25, y=7,
                  team=None, espn_team_id=99)
        set_final(database, 20, 15)
        scores = shot_value.summarize(database)['scores']
        assert [entry['side'] for entry in [scores['worst']]] != ['espn:99']
        assert scores['sides_checked'] == 2, (
            'the game was touched, so both sides the archive names are '
            'accounted for')
        assert scores['sides_with_nothing_attributed'] == 2
        assert scores['worst_read'] is None, (
            'no side here holds a shot, so there is no reading to judge')

    def test_a_game_with_no_stored_score_is_not_checked(self, database):
        add_shots(database, count=10, attempted=2, made=True, x=25, y=7)
        assert shot_value.summarize(database)['scores'][
            'sides_checked'] == 0

    def test_the_worst_gap_is_the_worst_one_not_the_first(self, database):
        add_shots(database, count=10, attempted=2, made=True, x=25, y=7)
        add_shots(database, count=10, attempted=2, made=True, x=25, y=7,
                  team=AWAY, espn_team_id=44, start=100)
        set_final(database, 21, 60)
        worst = shot_value.summarize(database)['scores']['worst']
        assert worst['side'] == AWAY, (
            'reporting the first disagreement instead of the largest hides '
            'the one worth looking at')
        assert worst['difference'] == -40

    def test_nothing_checked_is_not_a_pass(self, database, tmp_path, capsys):
        add_shots(database, count=10, attempted=2, made=True, x=25, y=7)
        add_shots(database, count=10, attempted=3, made=False, x=25, y=30,
                  start=100)
        assert shot_value.summarize(database)['scores']['holds'] is False
        assert shot_value.main(['--db', str(tmp_path / 'cbb.db')]) == 1, (
            'a run that corroborated nothing must not read as a run that '
            'agreed')
        assert 'no side could be checked' in capsys.readouterr().out, (
            'a run that checked nothing and a run that disagreed are '
            'different faults and have to say which happened')

    def test_a_disagreement_makes_the_run_fail(self, database, tmp_path,
                                               capsys):
        add_shots(database, count=10, attempted=2, made=True, x=25, y=7)
        add_shots(database, count=10, attempted=3, made=False, x=25, y=30,
                  start=100)
        set_final(database, 44, 0)
        assert shot_value.main(['--db', str(tmp_path / 'cbb.db')]) == 1
        assert 'do not match' in capsys.readouterr().out


class TestTheReport:
    def test_it_says_when_the_geometry_holds(self, database):
        add_shots(database, count=10, attempted=2, made=True, x=25, y=7)
        add_shots(database, count=10, attempted=3, made=False, x=25, y=30,
                  start=100)
        text = shot_value.render(shot_value.summarize(database))
        assert 'the check holds' in text
        assert '| 2 | 0-4 ft (pooled) | 10 |' in text

    def test_it_refuses_to_pass_off_a_broken_grid_as_a_measurement(
            self, database):
        add_shots(database, count=10, attempted=3, made=True, x=25, y=7)
        add_shots(database, count=10, attempted=2, made=True, x=25, y=45,
                  start=100)
        text = shot_value.render(shot_value.summarize(database))
        assert 'THE GEOMETRY CHECK FAILED' in text
        assert 'nothing should be rated off it' in text

    def test_it_says_the_fit_was_not_held_out(self, database):
        add_shots(database, count=10, attempted=2, made=True, x=25, y=7)
        add_shots(database, count=10, attempted=3, made=False, x=25, y=30,
                  start=100)
        text = shot_value.render(shot_value.summarize(database))
        assert 'not a finding' in text, (
            'a fit reported on the shots it was fitted to has to say so'
        )
        assert 'pooled bands cost' in text, (
            'the sum does not come out exactly zero, and the reason is the '
            'bands that borrowed a rate rather than anything measured')

    def test_nothing_to_measure_is_said_plainly(self, database):
        assert 'nothing to measure' in shot_value.render(
            shot_value.summarize(database))


class TestTheEntryPoint:
    def test_main_runs_the_measurement_and_writes_its_report(self, database,
                                                             tmp_path):
        add_shots(database, count=10, attempted=2, made=True, x=25, y=7)
        add_shots(database, count=10, attempted=3, made=False, x=25, y=30,
                  start=100)
        set_final(database, 20, 0)
        report = tmp_path / 'out' / 'shots.json'
        code = shot_value.main(['--db', str(tmp_path / 'cbb.db'),
                                '--season', '2027',
                                '--report', str(report)])
        assert code == 0
        written = json.loads(report.read_text())
        assert written['shots'] == 20
        assert written['seasons'] == [2027]
        assert written['geometry']['holds'] is True
        assert written['model']['rates']['2|0-4 ft'] == pytest.approx(1.0)
        assert len(written['games']) == 1

    def test_a_season_that_is_not_asked_for_is_not_measured(self, database,
                                                            tmp_path):
        add_shots(database, count=4, attempted=2, made=True, x=25, y=7)
        measured = shot_value.summarize(database, [2026])
        assert measured['shots'] == 0, (
            'a measurement over every season when one was asked for is a '
            'different measurement'
        )


class TestTheWorkflowRunsIt:
    """A module a workflow invokes needs a test that invokes it: twice in a
    week this project put a module on main whose `main()` was broken because
    every test drove the functions under it."""

    def test_the_collector_run_also_measures_the_shots(self):
        import yaml
        from pathlib import Path
        workflow = yaml.safe_load(
            Path('.github/workflows/cbb-plays.yml').read_text())
        runs = [step.get('run') or '' for step
                in workflow['jobs']['collect']['steps']]
        measured = [run for run in runs if 'shot_value' in run]
        assert measured, (
            'the plays are collected to be measured; a run that collects '
            'them and measures nothing proves only that ESPN answered')
        assert '--report' in measured[0]


class TestASideWithNoShotsIsNotASideReadWrong:
    """Measured over the whole of 2025-26 (run 48391884675) the furthest-out
    side was 0 attributed against 102 on record: a side this archive holds no
    shot for. That is a fact about coverage, not about arithmetic.

    Two things were wrong. Checking only the rows this layer HOLDS meant a
    side whose shots were never stored was not checked at all, so the worst
    failure there is passed in silence while the sides around it agreed. And
    pooling such a side with the sides off by a basket hides both -- the
    misread, because a -102 dwarfs it, and the missing side, because it reads
    as though its shots were read wrong."""

    def test_a_side_with_no_stored_shots_is_still_checked(self, database):
        add_shots(database, count=10, attempted=2, made=True, x=25, y=7)
        set_final(database, 20, 102)
        scores = shot_value.summarize(database)['scores']
        assert scores['sides_checked'] == 2, (
            'the away side holds not one shot, and that is exactly the '
            'failure that must not pass in silence')
        assert scores['worst']['side'] == AWAY
        assert scores['worst']['difference'] == -102
        assert scores['worst']['shots_held'] is False

    def test_a_side_attributed_nothing_is_counted_apart(self, database):
        add_shots(database, count=10, attempted=2, made=True, x=25, y=7)
        set_final(database, 20, 102)
        scores = shot_value.summarize(database)['scores']
        assert scores['sides_with_nothing_attributed'] == 1
        assert scores['sides_matching'] == 1, (
            'the home side was attributed its 20 exactly')

    def test_the_worst_read_ignores_the_sides_with_no_shots(self, database):
        """The point of the split: a misread must stay visible behind a side
        the archive holds nothing for."""
        add_shots(database, count=10, attempted=2, made=True, x=25, y=7)
        set_final(database, 23, 102)
        scores = shot_value.summarize(database)['scores']
        assert scores['worst']['side'] == AWAY, (
            'the away side is further out in absolute terms')
        assert scores['worst_read']['side'] == HOME, (
            'but the only side whose shots we hold is the home one, and a '
            '-3 on it is the number that says the reading is off')
        assert scores['worst_read']['difference'] == -3
        assert scores['worst_read']['shots_held'] is True

    def test_both_are_said_in_the_report(self, database):
        add_shots(database, count=10, attempted=2, made=True, x=25, y=7)
        set_final(database, 23, 102)
        text = shot_value.render(shot_value.summarize(database))
        assert 'attributed nothing at all' in text
        assert 'furthest out of the sides we DO hold shots for' in text
        assert HOME in text and AWAY in text

    def test_nothing_is_said_when_every_side_has_shots(self, database):
        add_shots(database, count=10, attempted=2, made=True, x=25, y=7)
        add_shots(database, count=5, attempted=3, made=True, x=25, y=30,
                  team=AWAY, espn_team_id=44, start=100)
        set_final(database, 20, 15)
        text = shot_value.render(shot_value.summarize(database))
        assert 'attributed nothing at all' not in text, (
            'a line about missing sides where there are none is noise')

    def test_a_game_this_layer_never_touched_is_not_counted_against_it(
            self, database):
        """The denominator is the games this layer HAS plays for. Counting
        every game in the archive would report a season as 99% wrong until
        the last game was collected."""
        add_shots(database, count=10, attempted=2, made=True, x=25, y=7)
        add_shots(database, count=10, attempted=2, made=True, x=25, y=7,
                  team=AWAY, espn_team_id=44, start=100)
        set_final(database, 20, 20)
        database.execute(
            'INSERT INTO game (game_key, provider_id, season, season_label,'
            ' season_type, status, start_date, start_date_utc,'
            ' playing_date, home_team_key, away_team_key, home_points,'
            ' away_points, rateable, division_one, exclusions)'
            ' VALUES (?, 777, 2027, ?, ?, ?, ?, ?, ?, ?, ?, 80, 70, 1, 1,'
            ' ?)',
            ('ncaambb:cbbd:game:777', '2026-27', 'regular', 'final',
             '2025-11-05T01:00:00.000Z', '2025-11-05', '2025-11-04', HOME,
             AWAY, '[]'))
        database.commit()
        scores = shot_value.summarize(database)['scores']
        assert scores['sides_checked'] == 2, (
            'the uncollected game has no plays here, so it is not this '
            "measurement's to be wrong about")
        assert scores['holds'] is True
