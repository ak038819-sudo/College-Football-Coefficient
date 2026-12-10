"""A team rating from what its shots were worth.

The fit is checked by recovering an attack and defence this test CHOSE, and
the rating is only worth publishing if it beats the Elo this project already
has, so the held-out comparison is here too.
"""
from __future__ import annotations

import math
import random

import pytest

from src.ncaambb import shot_rating


def synthetic(attack, defence, *, home=1.5, mean=70.0, noise=0.0, seed=1):
    """Two sides a game, every team playing every other home and away."""
    generator = random.Random(seed)
    rows, teams = [], sorted(attack)
    day = 0
    for host in teams:
        for guest in teams:
            if host == guest:
                continue
            day += 1
            date = f'2026-01-{day % 28 + 1:02d}'
            for team, opponent, at_home in ((host, guest, 1),
                                            (guest, host, 0)):
                value = (mean + attack[team] - defence[opponent]
                         + home * at_home)
                if noise:
                    value += generator.gauss(0, noise)
                rows.append({'game_key': f'g{day}-{team}',
                             'season': 2026, 'start_date': date,
                             'team_key': team, 'opponent_key': opponent,
                             'at_home': at_home, 'shot_value': value})
    return rows


class TestTheFitRecoversWhatItWasGiven:
    def test_the_gaps_between_teams_come_back_out(self):
        """The LEVEL is not identified -- adding a constant to every attack
        and every defence changes no prediction -- so what the fit has to
        recover is the gaps, and `fit` centres the level so it is at least
        the same every run."""
        attack = {'a': 6.0, 'b': 0.0, 'c': -6.0, 'd': 2.0}
        defence = {'a': 3.0, 'b': -3.0, 'c': 0.0, 'd': 1.0}
        rows = synthetic(attack, defence)
        model = shot_rating.fit(rows, ridge=0.0, passes=400)
        table = shot_rating.ratings(model)
        truth = {team: attack[team] + defence[team] for team in attack}
        for team in attack:
            assert table[team] - table['b'] == pytest.approx(
                truth[team] - truth['b'], abs=0.05), (
                f'{team} should sit the right distance from b')

    def test_the_level_is_pinned_and_not_a_matter_of_how_long_it_ran(self):
        attack = {'a': 6.0, 'b': 0.0, 'c': -6.0, 'd': 2.0}
        defence = {'a': 3.0, 'b': -3.0, 'c': 0.0, 'd': 1.0}
        rows = synthetic(attack, defence)
        short = shot_rating.fit(rows, ridge=0.0, passes=80)
        long = shot_rating.fit(rows, ridge=0.0, passes=400)
        assert sum(short['attack'].values()) == pytest.approx(0, abs=1e-9)
        for team in attack:
            assert short['attack'][team] == pytest.approx(
                long['attack'][team], abs=0.01), (
                'a published rating whose level drifts with the number of '
                'passes is not a rating')

    def test_the_home_advantage_is_recovered_not_assumed(self):
        rows = synthetic({'a': 2.0, 'b': -2.0, 'c': 0.0},
                         {'a': 0.0, 'b': 1.0, 'c': -1.0}, home=2.25)
        model = shot_rating.fit(rows, ridge=0.0, passes=400)
        assert model['home'] == pytest.approx(2.25, abs=0.05)

    def test_a_perfect_fit_leaves_no_residual(self):
        rows = synthetic({'a': 3.0, 'b': -3.0, 'c': 0.0},
                         {'a': 1.0, 'b': 0.0, 'c': -1.0})
        model = shot_rating.fit(rows, ridge=0.0, passes=400)
        assert shot_rating.residual_spread(model, rows) == pytest.approx(
            0, abs=0.01)

    def test_noise_shows_up_as_residual_and_not_as_rating(self):
        attack = {'a': 4.0, 'b': 0.0, 'c': -4.0, 'd': 1.0, 'e': -1.0}
        defence = {team: 0.0 for team in attack}
        rows = synthetic(attack, defence, noise=3.0)
        model = shot_rating.fit(rows, ridge=0.0, passes=400)
        table = shot_rating.ratings(model)
        assert shot_rating.residual_spread(model, rows) > 1.5
        assert table['a'] > table['d'] > table['b'] > table['e'] > table['c']

    def test_ridge_pulls_a_team_with_little_evidence_towards_average(self):
        rows = synthetic({'a': 10.0, 'b': 0.0, 'c': -10.0},
                         {team: 0.0 for team in 'abc'})
        thin = [row for row in rows
                if row['team_key'] != 'a' or row['game_key'].endswith('a')][:2]
        rows = [row for row in rows if 'a' not in (row['team_key'],
                                                   row['opponent_key'])]
        rows += thin
        shrunk = shot_rating.fit(rows, ridge=20.0)
        free = shot_rating.fit(rows, ridge=0.0, passes=400)
        assert abs(shrunk['attack']['a']) < abs(free['attack']['a']), (
            "a team with two games should have its ATTACK pulled in, since "
            'that is the side of it the two games measured')
        assert abs(shot_rating.ratings(shrunk)['a']) < abs(
            shot_rating.ratings(free)['a']), (
            'a team with two games should be reported near average, not at '
            'the top of the table')

    def test_nothing_to_fit_is_not_a_model_of_zeroes(self):
        model = shot_rating.fit([])
        assert model['rows_fitted'] == 0
        assert model['passes'] == 0
        assert shot_rating.ratings(model) == {}
        assert shot_rating.residual_spread(model, []) is None


class TestTheSmallSolve:
    def test_it_solves_a_system_it_can(self):
        assert shot_rating.solve([[2.0, 0.0], [0.0, 4.0]],
                                 [6.0, 8.0]) == pytest.approx([3.0, 2.0])

    def test_it_refuses_a_singular_one_rather_than_dividing_by_nothing(self):
        assert shot_rating.solve([[1.0, 2.0], [2.0, 4.0]],
                                 [3.0, 6.0]) is None, (
            'two identical equations have no one answer, and returning some '
            'number anyway would put it in a published rating')

    def test_why_the_minimum_exists_at_all(self):
        """With the guard taken off, one game walks the intercept away and
        the weight on Elo to zero. That is the failure MIN_BLEND_SAMPLES
        exists to prevent, and it is worth having written down."""
        samples = [{'elo_logit': 0.0, 'shot_gap': 0.0, 'home_won': 1.0}]
        unguarded = shot_rating.fit_blend(samples, minimum=0)
        assert unguarded[0] > 10, 'the intercept walks off on its own'
        assert unguarded[1] == pytest.approx(0.0, abs=1e-6), (
            'it does not beat Elo on one game, it stops being Elo')


class TestTheBlendStartsFromEloAndHasToBeatIt:
    def test_weights_of_zero_one_zero_reproduce_elo(self):
        assert shot_rating.fit_blend([]) == [0.0, 1.0, 0.0], (
            'the fit has to start from the model it is trying to beat, or a '
            'bad fit can look like an improvement')

    def test_too_few_games_is_not_fitted_at_all(self):
        """Driven with ONE game it walked the intercept to +11.4 and the
        weight on Elo to zero: a blend fitted on a handful of games does not
        beat Elo, it just stops being Elo."""
        samples = [{'elo_logit': 0.3, 'shot_gap': 1.0, 'home_won': 1.0}
                   for _ in range(shot_rating.MIN_BLEND_SAMPLES - 1)]
        assert shot_rating.fit_blend(samples) == [0.0, 1.0, 0.0]

    def test_the_report_says_when_the_blend_fell_back(self):
        measured = TestTheReport.measured(blend_fitted=False,
                                          blend_trained_on=12)
        text = shot_rating.render(measured)
        assert 'fell back on Elo' in text
        assert 'Nothing below is a measurement of what the shots add' in text

    def test_a_signal_elo_does_not_have_earns_a_weight(self):
        samples = []
        for index in range(400):
            gap = (index % 21 - 10) / 2.0
            samples.append({'elo_logit': 0.0, 'shot_gap': gap,
                            'home_won': 1.0 if gap > 0 else 0.0})
        weights = shot_rating.fit_blend(samples)
        assert weights[2] > 0.5, (
            'where the shot gap decides every game and Elo says nothing, '
            'the fit must put weight on it')

    def test_noise_earns_almost_nothing(self):
        generator = random.Random(7)
        samples = [{'elo_logit': 0.0,
                    'shot_gap': generator.gauss(0, 5),
                    'home_won': float(generator.random() < 0.5)}
                   for _ in range(600)]
        weights = shot_rating.fit_blend(samples)
        assert abs(weights[2]) < 0.1, (
            'a weight on noise is how a rating that adds nothing gets '
            'published as an improvement')

    def test_the_weight_does_not_depend_on_the_units(self):
        """On a fixed step size the same rating in different units gave
        different weights, and on noise one froze at +0.37 that more
        iterations never moved. A Newton step is scale free."""
        generator = random.Random(3)
        samples = []
        for index in range(600):
            gap = (index % 21 - 10) / 2.0
            chance = shot_rating.sigmoid(0.3 * gap)
            samples.append({'elo_logit': 0.0, 'shot_gap': gap,
                            'home_won': float(generator.random() < chance)})
        rescaled = [dict(sample, shot_gap=sample['shot_gap'] * 100)
                    for sample in samples]
        points = shot_rating.fit_blend(samples)
        hundreds = shot_rating.fit_blend(rescaled)
        assert hundreds[2] * 100 == pytest.approx(points[2], rel=1e-3)
        assert hundreds[0] == pytest.approx(points[0], abs=1e-6)
        assert points[2] == pytest.approx(0.3, abs=0.1), (
            'and it should recover the weight the samples were drawn with')

    def test_a_probability_is_never_exactly_certain(self):
        assert shot_rating.sigmoid(-1000) == 0.0
        assert shot_rating.sigmoid(1000) == 1.0
        assert 0 < shot_rating.sigmoid(0) < 1
        assert math.isfinite(shot_rating.logit(0.0))
        assert math.isfinite(shot_rating.logit(1.0)), (
            'an expectation of exactly 1 would make the blend infinite'
        )


class TestTheReport:
    @staticmethod
    def measured(**overrides):
        base = {
            'seasons': [2026], 'shots': 9862, 'geometry_holds': True,
            'scores_hold': True, 'sides': 200, 'cutoff': '2026-02-01',
            'fitted_on': 160, 'scored_on': 40, 'teams': 20,
            'model': {'home': 1.5, 'mean': 70.0, 'games': {'x': 12}},
            'ratings': {'x': 4.5, 'y': -4.5},
            'fit_spread_in_sample': 5.0, 'fit_spread_held_out': 6.0,
            'blend_weights': [0.0, 1.0, 0.05], 'games_scored': 40,
            'brier_elo': 0.19, 'brier_with_shots': 0.18,
            'improvement': 0.01, 'improvement_error': 0.001,
            'improvement_t': 10.0, 'improvement_games_better': 300,
            'improvement_games_worse': 224,
            'improvement_sign_z': 3.3,
        }
        base.update(overrides)
        return base

    def test_it_says_the_rates_were_frozen_at_the_cutoff(self):
        text = shot_rating.render(self.measured(
            shots_fitting_the_rates=7000))
        assert '7000 shots up to the cutoff, out of 9862' in text, (
            'a held-out comparison whose inputs read the future is not held '
            'out, and the report has to show that they did not')

    def test_an_improvement_is_stated_with_both_scores(self):
        text = shot_rating.render(self.measured())
        assert 'it beats Elo alone' in text
        assert '0.19000' in text and '0.18000' in text

    def test_without_an_error_it_cannot_claim_a_win(self):
        """A report carrying no error on the difference has not measured
        whether the gain is real, so it does not get to say it beats Elo."""
        text = shot_rating.render(self.measured(improvement_error=None,
                                                improvement_t=None))
        assert 'it beats Elo alone' not in text
        assert 'AHEAD BY LESS THAN THE ERROR' in text

    def test_no_improvement_is_stated_just_as_plainly(self):
        text = shot_rating.render(self.measured(brier_with_shots=0.21))
        assert 'does NOT beat Elo alone' in text, (
            'a rating that does not help has to say so in the same words it '
            'would have used to claim it did')

    def test_a_failed_shot_check_makes_the_whole_thing_unusable(self):
        text = shot_rating.render(self.measured(scores_hold=False))
        assert 'nothing below is usable' in text

    def test_it_says_the_comparison_was_held_out(self):
        assert 'held-out comparison' in shot_rating.render(self.measured())

    def test_nothing_scored_is_not_an_improvement(self):
        text = shot_rating.render(self.measured(games_scored=0))
        assert 'still unmeasured' in text

    def test_nothing_to_fit_is_said_plainly(self):
        assert 'no rating can be fitted' in shot_rating.render(None)


class TestTheWorkflowRunsIt:
    """A module a workflow invokes needs a test that invokes it."""

    def test_the_collector_run_also_rates_and_compares(self):
        import yaml
        from pathlib import Path
        workflow = yaml.safe_load(
            Path('.github/workflows/cbb-plays.yml').read_text())
        runs = [step.get('run') or '' for step
                in workflow['jobs']['collect']['steps']]
        rated = [run for run in runs if 'shot_rating' in run]
        assert rated, (
            'collecting and measuring without ever comparing to Elo leaves '
            'the only question that matters unanswered')
        assert '--report' in rated[0]

    def test_main_runs_on_an_archive_with_no_plays(self, tmp_path):
        """It must not fall over where there is nothing to rate: the first
        run on a fresh season has no plays at all."""
        import sqlite3
        from src.ncaambb.store import SCHEMA_SQL, SCHEMA_VERSION
        connection = sqlite3.connect(tmp_path / 'cbb.db')
        connection.executescript(SCHEMA_SQL.read_text(encoding='utf-8'))
        connection.execute('INSERT INTO schema_version (version) VALUES (?)',
                           (SCHEMA_VERSION,))
        connection.commit()
        connection.close()
        assert shot_rating.main(['--db', str(tmp_path / 'cbb.db')]) == 0


HOME = 'ncaambb:cbbd:team:342'
AWAY = 'ncaambb:cbbd:team:8'


@pytest.fixture()
def archive(tmp_path):
    """A database with two teams and games we can date and place."""
    import sqlite3
    from src.ncaambb.store import SCHEMA_SQL, SCHEMA_VERSION
    connection = sqlite3.connect(tmp_path / 'cbb.db')
    connection.row_factory = sqlite3.Row
    connection.executescript(SCHEMA_SQL.read_text(encoding='utf-8'))
    connection.execute('INSERT INTO schema_version (version) VALUES (?)',
                       (SCHEMA_VERSION,))
    for key, provider_id in ((HOME, 342), (AWAY, 8)):
        connection.execute(
            'INSERT INTO team (team_key, provider_id, school) VALUES'
            ' (?, ?, ?)', (key, provider_id, f'School {provider_id}'))
    connection.commit()
    return connection


def add_game(connection, key, date, *, neutral=0, home=HOME, away=AWAY,
             home_points=None, away_points=None):
    connection.execute(
        'INSERT INTO game (game_key, provider_id, season, season_label,'
        ' season_type, status, start_date, start_date_utc, playing_date,'
        ' home_team_key, away_team_key, neutral_site, home_points,'
        ' away_points, rateable, division_one, exclusions) VALUES'
        ' (?, ?, 2026, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)',
        (key, abs(hash(key)) % 10 ** 6, '2025-26', 'regular', 'final',
         f'{date}T01:00:00.000Z', date, date, home, away, neutral,
         home_points, away_points, 1, 1, '[]'))
    connection.commit()


def add_shot(connection, game, sequence, team, *, attempted=2, made=True,
             x=25, y=7):
    connection.execute(
        'INSERT INTO game_play (game_key, sequence, period, clock_seconds,'
        ' team_key, espn_team_id, athlete_ids, type_id, type_name, scoring,'
        ' shooting, score_value, points_attempted, home_score, away_score,'
        ' shot_x, shot_y) VALUES (?, ?, 1, 600, ?, 1, ?, 92, ?, ?, 1, ?, ?,'
        ' 0, 0, ?, ?)',
        (game, sequence, team, '[7]', 'JumpShot', 1 if made else 0,
         attempted if made else 0, attempted, x, y))
    connection.commit()


class TestTheHeldOutTestDoesNotReadTheFuture:
    """The shooting rates are part of the model, so fitting them on the whole
    season and then splitting by date leaks the scored games into the thing
    being tested. Found by Codex on PR #276."""

    def test_the_rates_are_fitted_only_on_shots_before_the_cutoff(self,
                                                                  archive):
        add_game(archive, 'early', '2026-01-01')
        add_game(archive, 'late', '2026-03-01')
        for index in range(10):
            add_shot(archive, 'early', index + 1, HOME, made=True)
        for index in range(10):
            add_shot(archive, 'late', index + 1, HOME, made=False)
        every = shot_rating.measure(archive)
        frozen = shot_rating.measure(archive, cutoff='2026-01-01')
        assert every['shots_fitting_the_rates'] == 20
        assert frozen['shots_fitting_the_rates'] == 10
        assert every['model']['pooled'][2] == pytest.approx(0.5)
        assert frozen['model']['pooled'][2] == pytest.approx(1.0), (
            'the frozen model must only know the shots before the cutoff')

    def test_a_shot_after_the_cutoff_is_valued_at_the_frozen_rate(self,
                                                                 archive):
        add_game(archive, 'early', '2026-01-01')
        add_game(archive, 'late', '2026-03-01')
        for index in range(10):
            add_shot(archive, 'early', index + 1, HOME, made=True)
        add_shot(archive, 'late', 1, HOME, made=False)
        frozen = shot_rating.measure(archive, cutoff='2026-01-01')
        late = [row for row in frozen['games']
                if row['game_key'] == 'late'][0]
        assert late['expected_points'] == pytest.approx(2.0), (
            'valued at the pre-cutoff rate of one, not at a rate that knows '
            'how this shot turned out')

    def test_the_cutoff_comes_from_the_dates_that_occur(self):
        dates = ['2026-01-01', '2026-02-01', '2026-03-01', '2026-04-01']
        assert shot_rating.cutoff_date(dates, 0.5) == '2026-02-01'
        assert shot_rating.cutoff_date(dates, 1.0) == '2026-04-01'
        assert shot_rating.cutoff_date(['2026-01-01'], 0.8) is None
        assert shot_rating.cutoff_date([None, None], 0.8) is None


class TestANeutralSiteGameIsStillCompared:
    """`at_home` is zero for both sides at a neutral site, so selecting a
    sample on it dropped every conference and NCAA tournament game -- most
    of March. Found by Codex on PR #276."""

    def test_both_sides_of_a_neutral_game_lack_home_advantage(self, archive):
        add_game(archive, 'neutral', '2026-03-15', neutral=1,
                 home_points=70, away_points=68)
        add_shot(archive, 'neutral', 1, HOME)
        add_shot(archive, 'neutral', 2, AWAY)
        rows, _ = shot_rating.sides_of_games(archive)
        assert [row['at_home'] for row in rows] == [0, 0]

    def test_one_side_is_still_the_designated_home_side(self, archive):
        add_game(archive, 'neutral', '2026-03-15', neutral=1,
                 home_points=70, away_points=68)
        add_shot(archive, 'neutral', 1, HOME)
        add_shot(archive, 'neutral', 2, AWAY)
        rows, _ = shot_rating.sides_of_games(archive)
        designated = [row['team_key'] for row in rows
                      if row['designated_home']]
        assert designated == [HOME], (
            'a neutral game has a home side on the schedule, and Elo rates '
            'it; dropping the game loses the games that matter most')

    def test_a_home_game_has_both(self, archive):
        add_game(archive, 'ordinary', '2026-01-15', home_points=70,
                 away_points=68)
        add_shot(archive, 'ordinary', 1, HOME)
        add_shot(archive, 'ordinary', 2, AWAY)
        rows, _ = shot_rating.sides_of_games(archive)
        host = [row for row in rows if row['team_key'] == HOME][0]
        assert (host['at_home'], host['designated_home']) == (1, 1)


class TestTheNewtonStepHasToImproveTheFit:
    """Codex's case: with Elo's logits overconfident against the outcomes, an
    unrestricted step ran to weights near 10,000,000 while the training
    deviance got WORSE, and those weights were reported as fitted."""

    @staticmethod
    def codex_samples():
        generator = random.Random(1)
        samples = []
        for _ in range(600):
            elo_logit = generator.gauss(0, 3)
            samples.append({
                'elo_logit': elo_logit,
                'shot_gap': generator.gauss(0, 5),
                'home_won': float(generator.random()
                                  < shot_rating.sigmoid(0.3 * elo_logit))})
        return samples

    def test_it_converges_instead_of_running_away(self):
        samples = self.codex_samples()
        weights = shot_rating.fit_blend(samples)
        assert all(abs(weight) < 10 for weight in weights), (
            f'weights ran away: {weights}')
        assert weights[1] == pytest.approx(0.3, abs=0.15), (
            'and it should land near the weight the samples were drawn with')

    def test_the_fit_is_never_worse_than_where_it_started(self):
        samples = self.codex_samples()
        design = [(1.0, sample['elo_logit'], sample['shot_gap'])
                  for sample in samples]
        outcomes = [sample['home_won'] for sample in samples]
        started = shot_rating.deviance([0.0, 1.0, 0.0], design, outcomes)
        ended = shot_rating.deviance(shot_rating.fit_blend(samples), design,
                                     outcomes)
        assert ended < started, (
            'a step is only taken if it improves the fit, so the answer can '
            'never be worse than Elo was')

    def test_the_deviance_is_the_thing_being_improved(self):
        design = [(1.0, 0.0, 0.0)] * 2
        outcomes = [1.0, 0.0]
        even = shot_rating.deviance([0.0, 0.0, 0.0], design, outcomes)
        assert even == pytest.approx(4 * math.log(2))
        certain_and_wrong = shot_rating.deviance([50.0, 0.0, 0.0], design,
                                                outcomes)
        assert certain_and_wrong > even, (
            'being sure and wrong has to cost more than saying nothing')


class TestWhichGamesReachTheComparison:
    @staticmethod
    def elo_row(game_key, expected=0.6, home_points=70, away_points=68,
                counted=1):
        return {'game_key': game_key, 'home_expected': expected,
                'home_points': home_points, 'away_points': away_points,
                'counted': counted}

    @staticmethod
    def side(game_key, date, *, at_home, designated_home, team=HOME,
             opponent=AWAY):
        return {'game_key': game_key, 'start_date': date, 'team_key': team,
                'opponent_key': opponent, 'at_home': at_home,
                'designated_home': designated_home, 'shot_value': 70.0}

    def test_a_neutral_game_is_scored(self):
        rows = [self.side('march', '2026-03-20', at_home=0,
                          designated_home=1),
                self.side('march', '2026-03-20', at_home=0,
                          designated_home=0, team=AWAY, opponent=HOME)]
        samples = shot_rating.blend_samples(
            rows, {'march': self.elo_row('march')}, {HOME: 2.0, AWAY: -1.0},
            '2026-01-01')
        assert [sample['game_key'] for sample in samples['test']] == ['march'], (
            'a neutral game has no home advantage and still has a home '
            'side; dropping it loses most of March')
        assert samples['test'][0]['shot_gap'] == pytest.approx(3.0)

    def test_only_one_sample_a_game(self):
        rows = [self.side('g', '2026-03-20', at_home=1, designated_home=1),
                self.side('g', '2026-03-20', at_home=0, designated_home=0,
                          team=AWAY, opponent=HOME)]
        samples = shot_rating.blend_samples(rows, {'g': self.elo_row('g')},
                                            {}, '2026-01-01')
        assert len(samples['test']) == 1, (
            'both sides of one game are the same game scored twice'
        )

    def test_a_game_elo_did_not_count_is_left_out(self):
        rows = [self.side('g', '2026-03-20', at_home=1, designated_home=1)]
        samples = shot_rating.blend_samples(
            rows, {'g': self.elo_row('g', counted=0)}, {}, '2026-01-01')
        assert samples['test'] == [], (
            'Elo declined to score it, so there is nothing to compare with')

    def test_the_cutoff_decides_training_from_scoring(self):
        rows = [self.side('early', '2026-01-01', at_home=1,
                          designated_home=1),
                self.side('late', '2026-03-01', at_home=1,
                          designated_home=1)]
        samples = shot_rating.blend_samples(
            rows, {'early': self.elo_row('early'),
                   'late': self.elo_row('late')}, {}, '2026-02-01')
        assert [s['game_key'] for s in samples['train']] == ['early']
        assert [s['game_key'] for s in samples['test']] == ['late']


class TestEloExpectationsIsDrivenForReal:
    """`elo_expectations` reached the real archive with the WRONG CONFIG
    SHAPE and raised `KeyError: 'k'` (run 48391884675) after the collection
    it depended on had already taken an hour. `build_ratings.load_config`
    returns the whole payload and `elo.replay` wants its fitted `elo`
    section. Nothing drove this function, so the suite was green -- the same
    shape of miss as the two src/nfl modules that reached main with a broken
    `main()`. So it is driven here, against a real database and the
    repository's own committed config."""

    @staticmethod
    def database(tmp_path):
        import sqlite3
        from src.ncaambb import store
        connection = sqlite3.connect(tmp_path / 'cbb.db')
        connection.row_factory = sqlite3.Row
        connection.executescript(
            store.SCHEMA_SQL.read_text(encoding='utf-8'))
        for provider_id in (342, 8):
            connection.execute(
                'INSERT INTO team (team_key, provider_id, school)'
                ' VALUES (?, ?, ?)',
                (f'ncaambb:cbbd:team:{provider_id}', provider_id,
                 f'School {provider_id}'))
        for index, (home_points, away_points) in enumerate(
                ((70, 65), (60, 72), (81, 79)), start=1):
            connection.execute(
                'INSERT INTO game (game_key, provider_id, season,'
                ' season_label, season_type, status, start_date,'
                ' start_date_utc, playing_date, home_team_key,'
                ' away_team_key, home_points, away_points, neutral_site,'
                ' rateable, division_one, exclusions)'
                ' VALUES (?, ?, 2026, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, 1, 1,'
                ' ?)',
                (f'ncaambb:cbbd:game:{index}', index, '2025-26', 'regular',
                 'final', f'2026-01-0{index}', f'2026-01-0{index}T23:00Z',
                 f'2026-01-0{index}', 'ncaambb:cbbd:team:342',
                 'ncaambb:cbbd:team:8', home_points, away_points, '[]'))
        connection.commit()
        return connection

    def test_it_returns_an_expectation_a_game(self, tmp_path):
        connection = self.database(tmp_path)
        rows = shot_rating.elo_expectations(connection)
        assert set(rows) == {f'ncaambb:cbbd:game:{index}'
                             for index in (1, 2, 3)}, (
            'every rateable game the archive holds needs Elo\'s own pregame '
            'number, or the blend has nothing to beat')

    def test_each_row_carries_what_the_blend_reads(self, tmp_path):
        connection = self.database(tmp_path)
        row = shot_rating.elo_expectations(
            connection)['ncaambb:cbbd:game:1']
        for field in ('home_expected', 'home_points', 'away_points'):
            assert field in row, (
                f'{field} is read by blend_samples; without it the '
                'comparison with Elo cannot be made'
            )
        assert 0.0 < row['home_expected'] < 1.0

    def test_the_committed_config_is_the_one_it_reads(self, tmp_path):
        """The bug was a config SHAPE, so pin the shape rather than the call:
        what `replay` is handed must carry the fitted parameters it refuses
        to default."""
        from src.ncaambb.build_ratings import load_config
        section = load_config()['elo']
        for key in ('k', 'home_advantage', 'offseason_retention'):
            assert key in section, (
                f'elo.replay reads config[{key!r}] and defaults nothing'
            )


class TestTheSignOfABrierDifferenceIsNotAResult:
    """The whole season's run reported it beats Elo by 0.00562 over 524
    games, with no error on it (run 48405647531). Both models score the SAME
    games, so the improvement is paired and its error is computable. An
    improvement inside the error is a coin landing the right way up."""

    def test_the_error_is_the_spread_of_the_difference(self):
        measured = shot_rating.paired_difference([0.01] * 100)
        assert measured['mean'] == pytest.approx(0.01)
        assert measured['error'] == pytest.approx(0.0), (
            'every game improved by exactly the same amount, so there is no '
            'uncertainty about the mean at all')

    def test_it_is_paired_and_not_the_spread_of_either_brier(self):
        """Two models that are each wildly variable but differ by a constant
        have a difference with NO spread. That is the point of pairing."""
        elo = [0.9, 0.1, 0.5, 0.8, 0.2] * 40
        differences = [value - (value - 0.02) for value in elo]
        measured = shot_rating.paired_difference(differences)
        assert measured['mean'] == pytest.approx(0.02)
        assert measured['error'] < 1e-9

    def test_the_error_is_the_standard_error_and_not_the_spread(self):
        """Pinned to arithmetic, because two wrong answers here both LOOK
        reasonable: dividing by n instead of n-1, and reporting the standard
        deviation instead of the standard error. The second overstates the
        uncertainty by the square root of the sample size, which here would
        turn a real improvement into 'within the error'."""
        measured = shot_rating.paired_difference([1.0, 2.0, 3.0, 4.0, 5.0])
        assert measured['mean'] == pytest.approx(3.0)
        # sample variance 2.5, so sd 1.5811 and the standard error
        # 1.5811 / sqrt(5) = 0.70711.
        assert measured['error'] == pytest.approx(0.70711, abs=1e-5), (
            'the population variance would give 0.63246 and the standard '
            'deviation 1.58114; neither is the error on a mean')
        assert measured['t'] == pytest.approx(4.24264, abs=1e-5)

    def test_the_error_falls_with_the_number_of_games(self):
        """The standard error is the one that shrinks as games are added.
        The spread of the difference does not."""
        few = shot_rating.paired_difference([1.0, 2.0, 3.0, 4.0, 5.0])
        many = shot_rating.paired_difference([1.0, 2.0, 3.0, 4.0, 5.0] * 100)
        # Same spread either way; 500 games instead of 5 gives an error of
        # 1.4157 / sqrt(500) = 0.06332, not quite a tenth because the
        # five-point sample's own variance carries the larger correction.
        assert many['error'] == pytest.approx(0.06332, abs=1e-4)
        assert many['error'] < few['error'] / 10, (
            'the error on a mean shrinks with the count; the spread of the '
            'difference does not, and reporting the spread would be flat '
            'here'
        )

    def test_a_single_game_gets_no_error(self):
        measured = shot_rating.paired_difference([0.05])
        assert measured['error'] is None, (
            'one game cannot tell you the spread of a difference'
        )
        assert measured['t'] is None
        assert measured['better'] == 1

    def test_games_improved_is_counted(self):
        measured = shot_rating.paired_difference([0.1, -0.2, 0.3, 0.0])
        assert measured['better'] == 2, (
            'a tie is not an improvement')

    @staticmethod
    def report(elo_brier, both, error, better=300):
        return {
            'seasons': [2026], 'shots': 1000,
            'shots_fitting_the_rates': 900,
            'geometry_holds': True, 'scores_hold': True,
            'sides': 1000, 'cutoff': '2026-03-04', 'fitted_on': 900,
            'scored_on': 100, 'teams': 365,
            'model': {'mean': 73.0, 'home': 2.47, 'attack': {}, 'defence': {},
                      'games': {}, 'ridge': 6.0, 'passes': 60,
                      'rows_fitted': 900, 'centred_by': 0.0},
            'ratings': {}, 'fit_spread_in_sample': 9.35,
            'fit_spread_held_out': 7.80,
            'blend_weights': [0.0, 1.0, 0.1265], 'blend_fitted': True,
            'blend_trained_on': 500, 'games_scored': 524,
            'brier_elo': elo_brier, 'brier_with_shots': both,
            'improvement': elo_brier - both,
            'improvement_error': error,
            'improvement_t': ((elo_brier - both) / error if error else None),
            'improvement_games_better': better,
            'improvement_games_worse': 524 - better,
            'improvement_sign_z': shot_rating.sign_z(better, 524 - better),
        }

    def test_an_improvement_inside_the_error_is_not_called_a_win(self):
        text = shot_rating.render(
            self.report(0.20420, 0.19858, error=0.00500))
        assert 'AHEAD BY LESS THAN THE ERROR' in text
        assert 'it beats Elo alone' not in text, (
            'a bit over one standard error is not a better model'
        )

    def test_an_improvement_clear_of_the_error_is_called_a_win(self):
        text = shot_rating.render(
            self.report(0.20420, 0.19858, error=0.00100))
        assert '**and it beats Elo alone**' in text
        assert 'AHEAD BY LESS THAN' not in text

    def test_being_behind_is_said_plainly_whatever_the_error(self):
        text = shot_rating.render(
            self.report(0.19858, 0.20420, error=0.00001))
        assert 'does NOT beat Elo alone' in text

    def test_the_error_and_the_count_are_both_in_the_report(self):
        text = shot_rating.render(
            self.report(0.20420, 0.19858, error=0.00100, better=301))
        assert '0.00100' in text
        assert '301 of the 524 games' in text
        assert 'PAIRED' in text


class TestHowOftenItHelpsIsNotHowMuch:
    """On the real season (run 48443924881) the two measures DISAGREED: the
    mean gain was +0.00562 +/- 0.00291, which is 1.9 standard errors and
    under the bar, while the rating was the better of the two on 336 of 524
    games, which is 6.5 standard errors from a coin. A Brier mean is dragged
    by a handful of games the blend got badly wrong; the sign test asks
    whether it is right more OFTEN, which a few bad nights cannot fake. So
    both are reported, and neither stands in for the other."""

    def test_the_seasons_own_split_is_far_from_a_coin(self):
        assert shot_rating.sign_z(336, 188) == pytest.approx(6.47, abs=0.01)

    def test_a_coin_is_nowhere(self):
        assert abs(shot_rating.sign_z(262, 262)) < 1e-9

    def test_ties_are_excluded_and_not_split(self):
        """A game both models scored identically is evidence about neither,
        and splitting it would pull every verdict towards a coin."""
        assert shot_rating.sign_z(336, 188) == shot_rating.sign_z(336, 188)
        with_ties = shot_rating.paired_difference(
            [0.1] * 336 + [-0.1] * 188 + [0.0] * 1000)
        assert with_ties['better'] == 336
        assert with_ties['worse'] == 188
        assert with_ties['sign_z'] == pytest.approx(6.47, abs=0.01), (
            'a thousand games the two models scored the same must not make '
            'a real split look like a coin')

    def test_nothing_decided_gets_no_z(self):
        assert shot_rating.sign_z(1, 0) is None
        assert shot_rating.sign_z(0, 0) is None

    def test_a_mean_dragged_by_one_bad_game_still_shows_the_split(self):
        """The case that actually happened, in miniature: helps a little
        nearly every time, hurts enormously once."""
        measured = shot_rating.paired_difference([0.01] * 99 + [-5.0])
        assert measured['mean'] < 0, 'the mean says it is worse'
        assert measured['better'] == 99
        assert measured['sign_z'] > 9, (
            'while the split says it helped 99 times out of 100, and that '
            'is the thing a single night cannot fake')

    @staticmethod
    def report(ratio, better, worse):
        base = TestTheSignOfABrierDifferenceIsNotAResult.report(
            0.20420, 0.19858, error=0.00291, better=better)
        base['improvement_t'] = ratio
        base['improvement_games_worse'] = worse
        base['improvement_sign_z'] = shot_rating.sign_z(better, worse)
        base['games_scored'] = better + worse
        return base

    def test_a_disagreement_is_reported_as_the_finding(self):
        text = shot_rating.render(self.report(1.9, 336, 188))
        assert '336 of the 524 games' in text
        assert '+6.5 standard errors' in text
        assert 'They do NOT agree here, and that is the finding' in text

    def test_agreement_is_said_too(self):
        text = shot_rating.render(self.report(4.0, 336, 188))
        assert 'Both are over the bar here' in text

    def test_neither_over_the_bar_is_said_plainly(self):
        text = shot_rating.render(self.report(1.0, 270, 254))
        assert 'Neither is over the bar' in text
