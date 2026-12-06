"""The estimated grades: the model, the fit, and the line between the two.

`src/nba/player_impact.py` fills 2001-02 to 2017-18 by estimating ESPN's two
per-game grades from the box-score line, and `src/nba/fit_player_impact.py`
fits the coefficients it reads against ESPN's own grades. The property this
file exists to defend is the one the layer could most easily lose: **AN
ESTIMATE MUST NEVER PASS FOR A MEASUREMENT**, in the stored row, in the
refresh that rewrites it, or in the fit that reads it back.

Every quantity is pinned to a LITERAL worked out by hand, not to the
modules' own constants: `assert rate == RATE_MINUTES * points / minutes`
restates the implementation and passes however wrong both are.

Each test here was checked against the mutation that breaks it.
"""

import json
import random

import pytest

from src.nba import fit_player_impact as fitter
from src.nba import identity, player_elo, player_impact, store

HOME_ID, AWAY_ID = 1, 2
HOME, AWAY = identity.team_key(HOME_ID), identity.team_key(AWAY_ID)
GAME, SECOND = '401500001', '401500002'
PLAYER_ID, OTHER_ID = 1966, 3975
PLAYER = identity.entity_key('player', PLAYER_ID)
OTHER = identity.entity_key('player', OTHER_ID)


def line(**kwargs):
    """One appearance as `player_impact.appearances` returns it.

    Chosen so every rate divides cleanly: 36 minutes means a per-36 rate is
    the raw count, which is what lets the arithmetic tests below be read by
    eye.
    """
    row = dict(person_key=PLAYER, game_key=identity.game_key(GAME),
               season=2004, team_key=HOME, home_away='home', started=1,
               minutes=36.0, plus_minus=8,
               points=24, rebounds=10, offensive_rebounds=3,
               defensive_rebounds=7, assists=5, steals=2, blocks=1,
               turnovers=4, fouls=3, field_goals_made=9,
               field_goals_attempted=18, threes_made=2, threes_attempted=5,
               free_throws_made=4, free_throws_attempted=6,
               own_field_goals_attempted=80, own_offensive_rebounds=10,
               own_possession_turnovers=14, own_total_turnovers=28,
               own_turnovers=14, own_free_throws_attempted=25,
               foe_field_goals_attempted=90, foe_offensive_rebounds=12,
               foe_possession_turnovers=16, foe_total_turnovers=32,
               foe_turnovers=16, foe_free_throws_attempted=15)
    row.update(kwargs)
    return row


def config(**kwargs):
    """A fitted config whose coefficients are all zero but one.

    Only the intercept and a single weight are non-zero, so a predicted
    grade is arithmetic a reader can check: offence = 2 + 0.5 x points/36.
    """
    def model(with_plus_minus):
        names = list(player_impact.feature_names(with_plus_minus))
        offense = [0.0] * len(names)
        offense[names.index('points_per_36')] = 0.5
        defense = [0.0] * len(names)
        defense[names.index('steals_per_36')] = -1.0
        return {'features': names,
                'offense': {'coefficients': offense, 'intercept': 2.0},
                'defense': {'coefficients': defense, 'intercept': -1.0}}
    settings = {'first_measured_season': 2019,
                'first_plus_minus_season': 2009,
                'fit_seasons': [2019, 2020],
                'models': {'with_plus_minus': model(True),
                           'box_only': model(False)},
                'validation': {}}
    settings.update(kwargs)
    return settings


def database(tmp_path, *, seasons=(2004,), season_type='regular',
             boxes=True, completed=1):
    connection = store.connect(tmp_path / 'nba.db')
    for key, team_id, name in ((HOME, HOME_ID, 'Home Club'),
                               (AWAY, AWAY_ID, 'Away Club')):
        connection.execute(
            'INSERT INTO team (team_key, team_id, name) VALUES (?, ?, ?)',
            (key, team_id, name))
    for key, person_id in ((PLAYER, PLAYER_ID), (OTHER, OTHER_ID)):
        connection.execute(
            'INSERT INTO person (person_key, athlete_id, full_name,'
            ' display_name) VALUES (?, ?, ?, ?)',
            (key, person_id, 'A Player', 'A Player'))
    for season in seasons:
        provider = '4015%05d' % season
        game_key = identity.game_key(provider)
        date = '%d-01-20' % season
        connection.execute(
            'INSERT INTO game (game_key, provider_id, season, season_label,'
            ' season_type, game_date, home_team_key, away_team_key,'
            ' home_team_id, away_team_id, home_points, away_points,'
            ' completed, rateable) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?,'
            ' 112, 104, ?, 1)',
            (game_key, provider, season, '%d-%02d' % (season - 1,
                                                      season % 100),
             season_type, date, HOME, AWAY, HOME_ID, AWAY_ID, completed))
        row = line(season=season, game_key=game_key)
        columns = (('person_key', 'game_key', 'season', 'season_type',
                    'game_date', 'team_key', 'opponent_key', 'home_away',
                    'played', 'started', 'minutes', 'plus_minus')
                   + player_impact.BOX_COLUMNS)
        values = (PLAYER, game_key, season, season_type, date, HOME, AWAY,
                  'home', 1, 1, row['minutes'], row['plus_minus'])
        values += tuple(row[column] for column in player_impact.BOX_COLUMNS)
        connection.execute(
            'INSERT INTO person_game (%s) VALUES (%s)'
            % (', '.join(columns), ', '.join('?' * len(columns))), values)
        if boxes:
            for team, foe, side in ((HOME, AWAY, 'own'), (AWAY, HOME, 'foe')):
                connection.execute(
                    'INSERT INTO team_game_box (game_key, team_key,'
                    ' opponent_key, season, season_type, game_date,'
                    ' field_goals_attempted, offensive_rebounds,'
                    ' possession_turnovers, total_turnovers, turnovers,'
                    ' free_throws_attempted) VALUES (?, ?, ?, ?, ?, ?, ?, ?,'
                    ' ?, ?, ?, ?)',
                    (game_key, team, foe, season, season_type, date,
                     row[f'{side}_field_goals_attempted'],
                     row[f'{side}_offensive_rebounds'],
                     row[f'{side}_possession_turnovers'],
                     row[f'{side}_total_turnovers'],
                     row[f'{side}_turnovers'],
                     row[f'{side}_free_throws_attempted']))
    connection.commit()
    return connection


# --- the feature vector --------------------------------------------------

class TestWhatTheModelReads:
    def test_the_plus_minus_feature_is_the_last_one_and_only_sometimes(self):
        # A coefficient vector is meaningless without its order, and the
        # two models differ by exactly this one column at the end.
        plain = player_impact.feature_names(False)
        wide = player_impact.feature_names(True)
        assert len(plain) == 17 and len(wide) == 18
        assert wide[:17] == plain
        assert wide[17] == 'plus_minus_per_36'
        assert plain[0] == 'points_per_36' and plain[-1] == 'started'

    def test_a_count_becomes_a_rate_per_36_minutes(self):
        # 24 points in 36 minutes is 24 per 36; in 18 minutes it is 48.
        names = player_impact.feature_names(True)
        values = player_impact.features(line(), True)
        assert values[names.index('points_per_36')] == 24.0
        half = player_impact.features(line(minutes=18.0), True)
        assert half[names.index('points_per_36')] == 48.0

    def test_minutes_and_the_start_go_in_as_themselves(self):
        names = player_impact.feature_names(True)
        values = player_impact.features(line(minutes=18.0, started=0), True)
        assert values[names.index('minutes')] == 18.0
        assert values[names.index('started')] == 0.0
        assert player_impact.features(line(started=1), True)[
            names.index('started')] == 1.0

    def test_a_missing_count_reads_as_a_zero_and_not_a_crash(self):
        # The archive leaves a column null rather than writing a zero in
        # the early seasons, and a null is a count of none.
        names = player_impact.feature_names(False)
        values = player_impact.features(line(blocks=None), False)
        assert values[names.index('blocks_per_36')] == 0.0

    def test_an_appearance_with_no_minutes_is_refused_not_guessed(self):
        # Every rate divides by the minutes, so a zero is not a small
        # number here, it is no number at all.
        with pytest.raises(player_impact.PlayerImpactError):
            player_impact.features(line(minutes=0.0), True)

    def test_the_prediction_is_the_intercept_plus_the_weighted_features(self):
        assert player_impact.predict([2.0, -3.0], 1.5, [4.0, 0.5]) == 8.0

    def test_a_vector_of_the_wrong_width_is_refused(self):
        # The one way a model silently becomes a different model: features
        # added at one end and coefficients read from the other.
        with pytest.raises(player_impact.PlayerImpactError):
            player_impact.predict([1.0, 2.0], 0.0, [1.0])


# --- possessions ---------------------------------------------------------

class TestThePossessionEstimate:
    def test_it_is_shots_not_rebounded_plus_turnovers_plus_a_trip_share(self):
        # 80 - 10 + 14 + 0.44 x 25 = 95.0, and the away side
        # 90 - 12 + 16 + 0.44 x 15 = 100.6.
        assert player_impact.box_possessions(line(), 'own') == 95.0
        assert round(player_impact.box_possessions(line(), 'foe'), 1) == 100.6

    def test_it_reads_the_derived_turnover_count_and_not_the_raw_total(self):
        # THE TRAP THIS GUARDS: 2001-02 to 2011-12 set `total_turnovers` to
        # the team's turnovers counted twice -- 28 here against a true 14 --
        # so reading the raw total inflates every possession count of those
        # ten seasons by about 15%. Taking the archive's derived column is
        # what keeps 2004 off a different ruler from 2019.
        assert player_impact.box_possessions(line(), 'own') == 95.0
        raw = line()
        raw.pop('own_possession_turnovers')
        assert player_impact.box_possessions(raw, 'own') == 109.0

    def test_the_raw_columns_are_only_a_fallback_in_that_order(self):
        without = line()
        without.pop('own_possession_turnovers')
        without['own_total_turnovers'] = None
        assert player_impact.box_possessions(without, 'own') == 95.0

    def test_a_player_is_exposed_to_his_share_of_the_minutes(self):
        # 36 of 48 minutes is three quarters of 95.0 possessions.
        assert player_impact.exposure(line(), 'own') == 71.25
        assert player_impact.exposure(line(minutes=24.0), 'own') == 47.5


# --- the committed model -------------------------------------------------

class TestLoadingTheFittedModel:
    def test_the_committed_config_is_the_one_this_code_evaluates(self):
        # Not a smoke test: `load` compares the config's feature NAMES with
        # the ones `features` now produces, so this fails the moment a
        # column is added here without refitting.
        settings = player_impact.load()
        assert settings['first_measured_season'] == 2019
        assert settings['first_plus_minus_season'] == 2009
        assert len(settings['models']['with_plus_minus']['features']) == 18
        assert len(settings['models']['box_only']['features']) == 17

    def test_a_config_fitted_on_other_features_is_refused(self, tmp_path):
        settings = config()
        settings['models']['box_only']['features'] = ['points_per_36']
        path = tmp_path / 'impact.json'
        path.write_text(json.dumps(settings), encoding='utf-8')
        with pytest.raises(player_impact.PlayerImpactError) as raised:
            player_impact.load(path)
        assert 'fitted on' in str(raised.value)

    def test_a_model_with_the_wrong_number_of_weights_is_refused(self,
                                                                 tmp_path):
        settings = config()
        settings['models']['with_plus_minus']['offense']['coefficients'] = [1.0]
        path = tmp_path / 'impact.json'
        path.write_text(json.dumps(settings), encoding='utf-8')
        with pytest.raises(player_impact.PlayerImpactError) as raised:
            player_impact.load(path)
        assert 'coefficients' in str(raised.value)

    def test_a_missing_model_names_the_command_that_writes_it(self, tmp_path):
        with pytest.raises(player_impact.PlayerImpactError) as raised:
            player_impact.load(tmp_path / 'nothing.json')
        assert 'fit_player_impact' in str(raised.value)


# --- which model a season gets -------------------------------------------

class TestWhichEvidenceASeasonGets:
    """The split is the feed's: a plus/minus exists from 2008-09 and never
    before it, and ESPN's own grades exist from 2018-19.
    """

    def test_a_measured_season_is_left_alone(self):
        assert player_impact.evidence_for(2019, config()) is None
        assert player_impact.evidence_for(2026, config()) is None

    def test_2008_09_to_2017_18_are_estimated_with_plus_minus(self):
        for season in (2009, 2013, 2018):
            assert (player_impact.evidence_for(season, config())
                    == 'estimated-box-and-plus-minus')

    def test_2001_02_to_2007_08_are_estimated_from_the_box_alone(self):
        for season in (2002, 2005, 2008):
            assert (player_impact.evidence_for(season, config())
                    == 'estimated-box')


# --- the appearances the estimate is built from --------------------------

class TestTheAppearancesRead:
    def test_both_sides_of_the_floor_come_back_on_one_row(self, tmp_path):
        # One row holds the player's line and BOTH teams' box scores, which
        # is what lets a grade be scaled by the possessions of the side it
        # belongs to. Joining the same box twice would make them equal.
        connection = database(tmp_path)
        rows = player_impact.appearances(connection, 2004)
        assert len(rows) == 1
        assert rows[0]['own_field_goals_attempted'] == 80
        assert rows[0]['foe_field_goals_attempted'] == 90

    def test_the_postseason_is_not_estimated(self, tmp_path):
        # The measured grades are regular season only, so an estimated
        # playoff grade would be a number with nothing to compare it to and
        # a replay the measured seasons never saw.
        connection = database(tmp_path, season_type='postseason')
        assert player_impact.appearances(connection, 2004) == []

    def test_an_unplayed_game_is_not_estimated(self, tmp_path):
        connection = database(tmp_path, completed=0)
        assert player_impact.appearances(connection, 2004) == []

    def test_a_game_with_no_team_box_score_is_left_out(self, tmp_path):
        # Rather than estimated from a possession count nobody has.
        connection = database(tmp_path, boxes=False)
        assert player_impact.appearances(connection, 2004) == []

    def test_an_appearance_of_no_minutes_is_left_out(self, tmp_path):
        connection = database(tmp_path)
        connection.execute('UPDATE person_game SET minutes = 0')
        connection.commit()
        assert player_impact.appearances(connection, 2004) == []


# --- the estimated rows --------------------------------------------------

class TestTheEstimatedGrades:
    def test_the_grade_is_the_rate_the_model_gives_times_the_exposure(self,
                                                                      tmp_path):
        # offence = 2 + 0.5 x 24 = 14.0 per 100, over 71.25 possessions is
        # 9.975 net points; defence = -1 - 1 x 2 = -3.0 per 100, over the
        # away side's 0.75 x 100.6 = 75.45 is -2.2635.
        connection = database(tmp_path)
        rows, evidence = player_impact.estimate_season(connection, 2004,
                                                       config())
        assert evidence == 'estimated-box'
        assert len(rows) == 1
        assert round(rows[0]['offense_net_points'], 4) == 9.975
        assert round(rows[0]['defense_net_points'], 4) == -2.2635
        assert rows[0]['offense_team_possessions'] == 71.25
        assert round(rows[0]['defense_team_possessions'], 4) == 75.45

    def test_every_row_says_it_is_an_estimate(self, tmp_path):
        connection = database(tmp_path)
        rows, _ = player_impact.estimate_season(connection, 2004, config())
        assert rows[0]['evidence'] == 'estimated-box'
        # And invents no source ids: there is no ESPN row behind an
        # estimate, and a made-up one would read as a crosswalk nobody
        # could audit.
        assert rows[0]['source_player_id'] == 'estimated'
        assert rows[0]['source_game_id'] == 'estimated'
        assert rows[0]['resolved_by'] == 'the box score'

    def test_a_measured_season_is_estimated_not_at_all(self, tmp_path):
        connection = database(tmp_path, seasons=(2019,))
        rows, evidence = player_impact.estimate_season(connection, 2019,
                                                       config())
        assert (rows, evidence) == ([], None)

    def test_a_side_with_no_possessions_gets_no_grade(self, tmp_path):
        # The rate would divide by zero on the replay's side, exactly as it
        # would for a measured row.
        connection = database(tmp_path)
        connection.execute(
            'UPDATE team_game_box SET field_goals_attempted = 0,'
            ' possession_turnovers = 0, total_turnovers = 0, turnovers = 0,'
            ' free_throws_attempted = 0, offensive_rebounds = 0')
        connection.commit()
        rows, _ = player_impact.estimate_season(connection, 2004, config())
        assert rows == []


class TestStoringThem:
    def measured_row(self, connection, season=2004, person_key=OTHER):
        connection.execute(
            'INSERT INTO player_net_points (person_key, game_key, season,'
            ' team_key, source_player_id, source_game_id, source_team_id,'
            ' home, started, played, seconds_played, offense_net_points,'
            ' defense_net_points, offense_team_possessions,'
            ' defense_team_possessions, resolved_by, evidence)'
            " VALUES (?, ?, ?, ?, '2544', '0022500001', '1610612737', 1, 1,"
            " 1, 2100, 6.0, -2.0, 60.0, 40.0, 'the id', ?)",
            (person_key, identity.game_key('4015%05d' % season), season,
             HOME, player_impact.MEASURED))
        connection.commit()

    def test_a_refresh_replaces_its_own_estimates(self, tmp_path):
        connection = database(tmp_path)
        first, _ = player_impact.estimate_season(connection, 2004, config())
        player_impact.replace_season(connection, 2004, first)
        stored = player_impact.replace_season(connection, 2004, first)
        assert stored == dict(stored=1, people=1, games=1)
        assert connection.execute(
            'SELECT COUNT(*) FROM player_net_points').fetchone()[0] == 1

    def test_it_never_deletes_a_measurement(self, tmp_path):
        # THE ONE MISTAKE THIS LAYER CANNOT MAKE. A measured row of the
        # same season survives an estimate pass over it.
        connection = database(tmp_path)
        self.measured_row(connection)
        rows, _ = player_impact.estimate_season(connection, 2004, config())
        player_impact.replace_season(connection, 2004, rows)
        kept = connection.execute(
            'SELECT evidence, COUNT(*) FROM player_net_points'
            ' GROUP BY evidence ORDER BY evidence').fetchall()
        assert [tuple(one) for one in kept] == [('espn-net-points', 1),
                                                ('estimated-box', 1)]

    def test_the_stored_row_carries_its_evidence_into_the_table(self,
                                                                tmp_path):
        connection = database(tmp_path)
        rows, _ = player_impact.estimate_season(connection, 2004, config())
        player_impact.replace_season(connection, 2004, rows)
        assert connection.execute(
            'SELECT evidence FROM player_net_points').fetchone()[0] == \
            'estimated-box'

    def test_a_row_stored_without_one_is_a_measurement_by_default(self,
                                                                   tmp_path):
        # The column's DEFAULT is what makes the migration safe: nine
        # seasons of rows written before it existed are ESPN's own.
        connection = database(tmp_path)
        connection.execute(
            'INSERT INTO player_net_points (person_key, game_key, season,'
            ' team_key, source_player_id, source_game_id, source_team_id,'
            ' home, started, played, seconds_played, offense_net_points,'
            ' defense_net_points, offense_team_possessions,'
            ' defense_team_possessions, resolved_by)'
            " VALUES (?, ?, 2004, ?, '1', '1', '1', 1, 1, 1, 1, 1.0, 1.0,"
            " 1.0, 1.0, 'the id')",
            (PLAYER, identity.game_key('401502004'), HOME))
        connection.commit()
        assert connection.execute(
            'SELECT evidence FROM player_net_points').fetchone()[0] == \
            'espn-net-points'


class TestWhichSeasonsAreWalked:
    def test_only_the_seasons_before_the_measured_ones(self, tmp_path):
        connection = database(tmp_path, seasons=(2004, 2018, 2019, 2026))
        assert player_impact.seasons_to_estimate(
            connection, config()) == [2004, 2018]

    def test_the_archive_floor_is_2001_02(self):
        # Before it there is no box-score line here to read, so there is
        # nothing to estimate from.
        assert player_impact.FIRST_SEASON == 2002

    def test_a_build_records_what_produced_the_rows(self, tmp_path):
        connection = database(tmp_path)
        reports = player_impact.build(connection, seasons=[2004],
                                      config=config())
        assert reports == [dict(season=2004, evidence='estimated-box',
                                stored=1, people=1, games=1)]
        snapshot = connection.execute(
            'SELECT kind, source FROM snapshot').fetchone()
        assert snapshot['kind'] == 'player_impact'
        assert snapshot['source'] == 'person_game and team_game_box'


# --- the fit -------------------------------------------------------------

class TestTheRidgeSolve:
    def straight(self, count=60):
        """Rows on an exact line, so the fit has one right answer."""
        design, targets = [], []
        for i in range(count):
            x, y = float(i % 7), float((i * 3) % 5)
            design.append([x, y])
            targets.append(4.0 + 2.0 * x - 0.5 * y)
        return design, targets

    def test_it_recovers_a_relationship_that_is_actually_there(self):
        design, targets = self.straight()
        coefficients, intercept = fitter.solve(design, targets, 1e-9)
        assert round(coefficients[0], 4) == 2.0
        assert round(coefficients[1], 4) == -0.5
        assert round(intercept, 4) == 4.0

    def test_the_penalty_shrinks_the_weights_toward_nothing(self):
        design, targets = self.straight()
        coefficients, _ = fitter.solve(design, targets, 1e9)
        assert all(abs(one) < 1e-4 for one in coefficients)

    def test_but_never_the_intercept_which_is_the_league_average(self):
        # A penalised intercept would shrink every estimate toward zero,
        # which is not the average of anything.
        design, targets = self.straight()
        _, intercept = fitter.solve(design, targets, 1e9)
        assert round(intercept, 6) == round(sum(targets) / len(targets), 6)

    def test_collinear_features_are_refused_rather_than_guessed(self):
        # Two columns saying the same thing make the weights arbitrary, not
        # merely wrong, and an arbitrary model would still evaluate.
        with pytest.raises(player_impact.PlayerImpactError) as raised:
            fitter._gauss([[1.0, 0.0], [0.0, 0.0]], [1.0, 1.0])
        assert 'collinear' in str(raised.value)

    def test_a_grade_is_read_as_a_rate_per_hundred_possessions(self):
        assert fitter.rates(dict(offense_net_points=9.975,
                                 defense_net_points=-2.2635,
                                 offense_team_possessions=71.25,
                                 defense_team_possessions=75.45)) == \
            pytest.approx((14.0, -3.0))

    def test_a_correlation_needs_two_points_and_some_spread(self):
        assert fitter._correlation([1.0], [2.0]) is None
        assert fitter._correlation([1.0, 1.0], [2.0, 3.0]) is None
        assert round(fitter._correlation([1.0, 2.0, 3.0],
                                         [2.0, 4.0, 6.0]), 6) == 1.0
        assert round(fitter._correlation([1.0, 2.0, 3.0],
                                         [6.0, 4.0, 2.0]), 6) == -1.0


class TestWhatTheFitIsAllowedToSee:
    def rows(self, count=40, season=2019, plus_minus=5):
        """Appearances whose box columns all move independently.

        Seeded rather than patterned on purpose: counts driven by one
        index are exact multiples of each other once divided by the same
        minutes, and a design of proportional columns is collinear, which
        the solve refuses rather than fits.
        """
        shuffle = random.Random(season)
        out = []
        for i in range(count):
            row = line(season=season, minutes=12.0 + shuffle.random() * 28.0,
                       plus_minus=plus_minus,
                       offense_net_points=1.0 + (i % 9) * 0.3,
                       defense_net_points=-0.5 - (i % 5) * 0.2,
                       offense_team_possessions=90.0 + (i % 11),
                       defense_team_possessions=88.0 + (i % 13))
            for column in player_impact.BOX_COLUMNS:
                row[column] = shuffle.randint(0, 24)
            row['started'] = i % 2
            row['person_key'] = identity.entity_key('player', 2000 + i)
            row['game_key'] = identity.game_key('%d%05d' % (season, i))
            row['game_date'] = '%d-01-%02d' % (season, 1 + i % 28)
            out.append(row)
        return out

    def test_a_held_out_season_is_not_in_its_own_training(self, tmp_path):
        rows = self.rows(season=2019) + self.rows(season=2020)
        model = fitter.fit(rows, with_plus_minus=False, exclude=(2020,))
        assert model['appearances'] == 40

    def test_an_appearance_with_no_plus_minus_is_dropped_only_there(self):
        rows = self.rows(count=20) + self.rows(count=20, plus_minus=None)
        assert fitter.fit(rows, with_plus_minus=True)['appearances'] == 20
        assert fitter.fit(rows, with_plus_minus=False)['appearances'] == 40

    def test_fitting_on_nothing_is_refused(self):
        with pytest.raises(player_impact.PlayerImpactError):
            fitter.fit(self.rows(), with_plus_minus=False, exclude=(2019,))

    def test_a_season_nothing_was_measured_in_scores_nothing(self):
        assert fitter.score_season(self.rows(), 2007,
                                   with_plus_minus=False) is None

    def test_the_score_compares_a_replayed_rating_and_not_a_residual(self):
        # Held out and scored against its own truth: the correlation is of
        # the rating each man ends the season on, which is what a reader
        # sees, and the two models must both be reported.
        rows = self.rows(season=2019) + self.rows(season=2020)
        score = fitter.score_season(rows, 2020, with_plus_minus=False)
        assert score['season'] == 2020 and score['people'] == 40
        assert score['appearances'] == 40
        assert -1.0 <= score['rating_correlation'] <= 1.0
        assert score['rating_rmse_impact'] >= 0.0

    def test_a_model_that_cannot_be_wrong_is_scored_as_right(self):
        # Grades that ARE an exact function of the box line, in both the
        # training season and the held-out one. The fit recovers the
        # function, so the estimated rating must equal the measured one.
        # This is the end-to-end check on the scoring harness: if it fitted
        # on the season it was scoring, or paired the wrong man's two
        # ratings, r would not come back at 1.
        rows = self.rows(count=120, season=2019) + self.rows(count=120,
                                                             season=2020)
        names = player_impact.feature_names(False)
        for row in rows:
            values = player_impact.features(row, False)
            made = (0.2 * values[names.index('points_per_36')]
                    - 0.1 * values[names.index('turnovers_per_36')] - 1.0)
            # Not the negative of the other half: two halves that cancel
            # leave every impact at zero, and a correlation between two
            # columns of zeros is a correlation between two sets of
            # rounding errors.
            allowed = (0.15 * values[names.index('blocks_per_36')]
                       + 0.05 * values[names.index('steals_per_36')] - 0.5)
            row['offense_net_points'] = (
                made * row['offense_team_possessions'] / 100.0)
            row['defense_net_points'] = (
                allowed * row['defense_team_possessions'] / 100.0)
        score = fitter.score_season(rows, 2019, with_plus_minus=False,
                                    lam=1e-6)
        assert score['rating_correlation'] > 0.999
        assert score['rating_rmse_impact'] < 0.01

    def test_only_espns_own_grades_are_fitted_on(self, tmp_path):
        # An estimate fitted on estimates is fitting on its own output.
        connection = database(tmp_path, seasons=(2004, 2019))
        rows, _ = player_impact.estimate_season(connection, 2004, config())
        player_impact.replace_season(connection, 2004, rows)
        assert fitter.training_rows(connection) == []
        TestStoringThem().measured_row(connection, season=2019,
                                       person_key=PLAYER)
        kept = fitter.training_rows(connection)
        assert [(row['person_key'], row['season']) for row in kept] == \
            [(PLAYER, 2019)]

    def test_the_config_states_the_two_floors_it_was_fitted_around(self):
        rows = self.rows(season=2019) + self.rows(season=2020)
        settings = fitter.configuration(rows, now=None)
        assert settings['first_measured_season'] == 2019
        assert settings['first_plus_minus_season'] == 2009
        assert settings['fit_seasons'] == [2019, 2020]
        assert set(settings['models']) == {'with_plus_minus', 'box_only'}
        assert set(settings['validation']) == {'with_plus_minus', 'box_only'}

    def test_what_it_writes_is_what_the_estimator_can_read(self, tmp_path):
        # The only thing that makes a fit worth anything: `load` checks the
        # feature names, so a config this writes must satisfy the module
        # that reads it.
        rows = self.rows(count=60, season=2019) + self.rows(count=60,
                                                            season=2020)
        path = tmp_path / 'impact.json'
        path.write_text(json.dumps(fitter.configuration(rows)),
                        encoding='utf-8')
        settings = player_impact.load(path)
        assert settings['fit_seasons'] == [2019, 2020]


# --- what the rating says about itself -----------------------------------

class TestWhatTheRatingSaysAboutItself:
    def test_the_box_estimate_still_stops_where_our_box_scores_do(self):
        # This module cannot reach further back: it reads a box-score line
        # per appearance and there is none before 2001-02. The REPLAY now
        # starts earlier still, on season-level grades
        # (src/nba/season_impact.py), which is a different tier.
        assert player_impact.FIRST_SEASON == 2002
        assert player_elo.APPEARANCE_FIRST_SEASON == 2002
        assert player_elo.FIRST_SEASON == 1974

    def test_the_accuracy_published_is_the_median_held_out_season(self):
        # Not the best of them: a page that quotes its best season is
        # quoting a number it cannot stand behind.
        settings = config(validation={
            'box_only': [{'rating_correlation': 0.70,
                          'rating_rmse_impact': 3.0},
                         {'rating_correlation': 0.80,
                          'rating_rmse_impact': 2.0},
                         {'rating_correlation': 0.90,
                          'rating_rmse_impact': 1.0}],
            'with_plus_minus': [{'rating_correlation': 0.93,
                                 'rating_rmse_impact': 1.5}]})
        out = player_elo.estimate_accuracy(settings)
        assert out['estimated-box'] == {'held_out_seasons': 3,
                                        'rating_correlation': 0.80,
                                        'rating_rmse_impact': 2.0}
        assert out['estimated-box-and-plus-minus']['rating_correlation'] == 0.93

    def test_an_even_number_of_seasons_takes_the_middle_pair(self):
        settings = config(validation={'box_only': [
            {'rating_correlation': 0.70, 'rating_rmse_impact': 3.0},
            {'rating_correlation': 0.80, 'rating_rmse_impact': 2.0}]})
        out = player_elo.estimate_accuracy(settings)
        assert out['estimated-box']['rating_correlation'] == 0.75

    def test_no_model_committed_is_no_accuracy_and_not_a_failure(self):
        # An export must not fail for want of a number nothing will read.
        assert player_elo.estimate_accuracy(config(validation={})) == {}

    def test_the_committed_model_measures_both_kinds_of_estimate(self):
        out = player_elo.estimate_accuracy()
        assert set(out) == {'estimated-box', 'estimated-box-and-plus-minus'}
        for kind, floor in (('estimated-box', 0.6),
                            ('estimated-box-and-plus-minus', 0.8)):
            assert out[kind]['held_out_seasons'] >= 5
            assert out[kind]['rating_correlation'] > floor
        # The plainer model is the weaker one, which is the whole reason
        # the page has to distinguish them.
        assert (out['estimated-box']['rating_correlation']
                < out['estimated-box-and-plus-minus']['rating_correlation'])

    def test_the_stored_model_publishes_the_accuracy_with_its_settings(self):
        assert set(player_elo.model_config(estimates={'a': 1})
                   ['estimate_accuracy']) == {'a'}

    def test_a_season_reports_the_weakest_evidence_it_holds(self, tmp_path):
        # A board's note has to describe the worst row on it, not the best.
        connection = database(tmp_path)
        TestStoringThem().measured_row(connection)
        rows, _ = player_impact.estimate_season(connection, 2004, config())
        player_impact.replace_season(connection, 2004, rows)
        assert player_elo.season_evidence(connection) == {2004: 'estimated-box'}

    def test_a_measured_season_reports_itself_as_measured(self, tmp_path):
        connection = database(tmp_path)
        TestStoringThem().measured_row(connection)
        assert player_elo.season_evidence(connection) == {
            2004: 'espn-net-points'}
