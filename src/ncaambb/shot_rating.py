"""A team rating from what its shots were worth, and whether it adds anything.

WHY THIS, AND WHY IT HAS TO BE TESTED AGAINST ELO. `shot_value` says what one
side's shots in one game were worth. That is not yet a rating: a side that
took good shots against the worst defence in the country has told us less
than one that took them in a conference final. So the per-game numbers are
OPPONENT-ADJUSTED here -- every team gets an attack and a defence, fitted so
that attack minus the opponent's defence explains what each side's shots were
worth -- and the team's rating is the two added together, in expected points
a game.

AND THEN THE QUESTION THAT MATTERS: does it beat what we already have? The
archive already carries an Elo that was fitted and held out
(`docs/basketball-elo.md`, Brier 0.18656). A new number is worth publishing
only if it predicts games Elo got wrong, so this module fits on the games
before a
cutoff and scores the games after it, against Elo's own expectation on
exactly the same games. A rating that does not improve that is reported as
not improving it.

NO NUMPY. It is not in this project's requirements and not imported anywhere
else in src/, so a ridge solved by matrix inversion would run here and fail
on a runner. The fit is coordinate descent, which suits the shape of the
problem -- one unknown per team per side -- and is checked against synthetic
games whose true attack and defence are known.
"""

from __future__ import annotations

import argparse
import json
import math
import sys
from pathlib import Path

from . import elo, shot_value
from .store import connect

# Ridge strength, in games: a team with this many games' worth of evidence is
# shrunk halfway to the average. Chosen, not fitted -- and `--ridge` exists
# so the choice can be measured rather than defended.
RIDGE = 6.0
PASSES = 60
# Where a season is cut for the held-out test. Fitting on four fifths of a
# season and scoring the last fifth is the same shape of test the Elo
# settings were chosen under.
HELD_OUT_FROM = 0.8
# How many standard errors an improvement has to clear before it is called
# an improvement. Both models score the same games, so the difference is
# paired and its error is computable; two is the usual bar and the point is
# that there IS a bar, rather than a sign.
CONFIDENT_T = 2.0


def cutoff_date(dates, share):
    """The date the season is cut at, from the dates that actually occur."""
    ordered = sorted({date for date in dates if date})
    if len(ordered) < 2:
        return None
    return ordered[max(1, int(len(ordered) * share)) - 1]


def measure(connection, seasons=None, *, cutoff=None):
    """What every side's shots were worth, at rates fitted BEFORE the cutoff.

    THE RATES ARE PART OF THE MODEL, so fitting them on the whole season and
    then splitting by date leaks the held-out games into the thing being
    tested: a shot's value would depend on how the rest of the season shot,
    including the games the comparison is scored on. Found by Codex on
    PR #276. With a cutoff the bands are fitted on the shots up to it and
    that frozen model values every shot, before and after.
    """
    rows = shot_value.shots(connection, seasons)
    fitted_on = ([row for row in rows if (row['start_date'] or '') <= cutoff]
                 if cutoff else rows)
    model = shot_value.fit(fitted_on)
    games = shot_value.per_game(rows, model)
    return {
        'shots': len(rows),
        'shots_fitting_the_rates': len(fitted_on),
        'geometry': shot_value.geometry_check(rows),
        'model': model,
        'games': games,
        'scores': shot_value.score_check(
            games, shot_value.finals(connection, seasons)),
    }


def sides_of_games(connection, seasons=None, *, cutoff=None):
    """Each side of each game: what its shots were worth, and the context.

    Two rows a game, one a side, carrying the opponent, whether the side had
    home advantage, and whether it was the DESIGNATED home side -- which are
    not the same thing at a neutral site, and conflating them dropped every
    conference and NCAA tournament game from the comparison.
    """
    measured = measure(connection, seasons, cutoff=cutoff)
    by_game = {}
    for row in measured['games']:
        by_game.setdefault(row['game_key'], []).append(row)
    context = {}
    query = ('SELECT game_key, season, home_team_key, away_team_key,'
             ' neutral_site, start_date_utc, home_points, away_points'
             ' FROM game WHERE home_points IS NOT NULL'
             ' AND away_points IS NOT NULL')
    parameters = []
    if seasons:
        query += ' AND season IN (%s)' % ','.join('?' for _ in seasons)
        parameters = list(seasons)
    for row in connection.execute(query, parameters):
        context[row['game_key']] = dict(row)
    rows = []
    for game_key, measured_sides in sorted(by_game.items()):
        game = context.get(game_key)
        if game is None or len(measured_sides) != 2:
            # A game whose final score we do not hold, or whose plays name
            # only one side, cannot be opponent-adjusted. Left out rather
            # than adjusted against a side we cannot name.
            continue
        for side in measured_sides:
            other = [row for row in measured_sides if row is not side][0]
            if side['team_key'] is None or other['team_key'] is None:
                continue
            rows.append({
                'game_key': game_key,
                'season': game['season'],
                'start_date': game['start_date_utc'],
                'team_key': side['team_key'],
                'opponent_key': other['team_key'],
                # Home ADVANTAGE: nobody has it at a neutral site.
                'at_home': int(side['team_key'] == game['home_team_key']
                               and not game['neutral_site']),
                # Home IDENTITY: which side the archive and Elo call home,
                # neutral or not. Used only to take one sample a game, so a
                # tournament game is compared rather than thrown away.
                'designated_home': int(side['team_key']
                                       == game['home_team_key']),
                'shot_value': side['expected_points'],
            })
    return sorted(rows, key=lambda row: (row['start_date'] or '',
                                         row['game_key'], row['team_key'])), \
        measured


def fit(rows, *, ridge=RIDGE, passes=PASSES):
    """Attack and defence per team, by coordinate descent on a ridge fit.

    The model is `shot value = mean + attack(team) - defence(opponent)
    + home`. Attack and defence are shrunk towards zero, never towards the
    mean, so a team with two games is reported near average rather than at
    the top of the table.
    """
    if not rows:
        return {'mean': 0.0, 'home': 0.0, 'attack': {}, 'defence': {},
                'centred_by': 0.0, 'games': {}, 'rows_fitted': 0,
                'ridge': ridge, 'passes': 0}
    attack = {row['team_key']: 0.0 for row in rows}
    defence = {row['opponent_key']: 0.0 for row in rows}
    for row in rows:
        attack.setdefault(row['opponent_key'], 0.0)
        defence.setdefault(row['team_key'], 0.0)
    mean = sum(row['shot_value'] for row in rows) / len(rows)
    home = 0.0
    attacking = {}
    defending = {}
    for row in rows:
        attacking.setdefault(row['team_key'], []).append(row)
        defending.setdefault(row['opponent_key'], []).append(row)
    done = 0
    for _ in range(passes):
        done += 1
        mean = sum(row['shot_value'] - attack[row['team_key']]
                   + defence[row['opponent_key']]
                   - home * row['at_home'] for row in rows) / len(rows)
        at_home = [row for row in rows if row['at_home']]
        if at_home:
            home = sum(row['shot_value'] - mean - attack[row['team_key']]
                       + defence[row['opponent_key']]
                       for row in at_home) / len(at_home)
        for team, played in attacking.items():
            attack[team] = sum(
                row['shot_value'] - mean + defence[row['opponent_key']]
                - home * row['at_home'] for row in played
            ) / (len(played) + ridge)
        for team, faced in defending.items():
            defence[team] = sum(
                mean + attack[row['team_key']] + home * row['at_home']
                - row['shot_value'] for row in faced
            ) / (len(faced) + ridge)
    # THE LEVEL IS OTHERWISE ARBITRARY. Adding the same constant to every
    # attack AND every defence changes no prediction, because a prediction
    # uses attack minus the OPPONENT's defence, so the two cancel. Left
    # alone, the rating's level would depend on how many passes were run.
    # Centring the attacks on zero pins it, and the league average sits in
    # `mean` where it can be read.
    shift = sum(attack.values()) / len(attack) if attack else 0.0
    attack = {team: value - shift for team, value in attack.items()}
    defence = {team: value - shift for team, value in defence.items()}
    return {
        'mean': mean,
        'home': home,
        'attack': attack,
        'defence': defence,
        'centred_by': shift,
        'games': {team: len(played) for team, played in attacking.items()},
        'rows_fitted': len(rows),
        'ridge': ridge,
        'passes': done,
    }


def ratings(model):
    """Each team's rating: attack plus defence, in expected points a game."""
    teams = set(model['attack']) | set(model['defence'])
    return {team: model['attack'].get(team, 0.0)
            + model['defence'].get(team, 0.0) for team in sorted(teams)}


def predicted(model, rows):
    """What the fit says each side's shots were worth, for a residual check."""
    return [model['mean'] + model['attack'].get(row['team_key'], 0.0)
            - model['defence'].get(row['opponent_key'], 0.0)
            + model['home'] * row['at_home'] for row in rows]


def residual_spread(model, rows):
    """Root mean squared error of the fit, in points, on these rows."""
    if not rows:
        return None
    guesses = predicted(model, rows)
    return math.sqrt(sum((row['shot_value'] - guess) ** 2
                         for row, guess in zip(rows, guesses)) / len(rows))


def sigmoid(value):
    if value < -60:
        return 0.0
    if value > 60:
        return 1.0
    return 1.0 / (1.0 + math.exp(-value))


def solve(matrix, vector):
    """A small symmetric system, by Gaussian elimination with pivoting.

    Three unknowns, so this is cheaper and clearer than a dependency. numpy
    is not in this project's requirements and is imported nowhere else in
    src/, so a fit that needed it would run here and fail on a runner.
    """
    size = len(vector)
    rows = [list(row) + [value] for row, value in zip(matrix, vector)]
    for column in range(size):
        pivot = max(range(column, size), key=lambda r: abs(rows[r][column]))
        if abs(rows[pivot][column]) < 1e-12:
            return None
        rows[column], rows[pivot] = rows[pivot], rows[column]
        for other in range(size):
            if other == column:
                continue
            factor = rows[other][column] / rows[column][column]
            for index in range(column, size + 1):
                rows[other][index] -= factor * rows[column][index]
    return [rows[index][size] / rows[index][index] for index in range(size)]


BLEND_RIDGE = 1e-6
BLEND_STEPS = 25
# Below this many training games the blend is not fitted at all: it falls
# back on Elo. Found by driving it with ONE game, where it walked the
# intercept to +11.4 and the weight on Elo to zero -- a blend fitted on a
# handful of games does not beat Elo, it just stops being Elo.
MIN_BLEND_SAMPLES = 200


def fit_blend(samples, *, steps=BLEND_STEPS, ridge=BLEND_RIDGE,
              minimum=MIN_BLEND_SAMPLES):
    """Logistic weights on Elo's expectation and the shot-value gap.

    Deliberately small: an intercept, Elo's own log-odds, and the difference
    in shot rating. Elo enters as its LOG-ODDS rather than as a rating gap,
    so that weights of (0, 1, 0) reproduce Elo exactly and the fit starts
    from the thing it has to beat.

    FITTED BY NEWTON STEPS, NOT GRADIENT DESCENT. On a fixed step size the
    answer depended on the SCALE of the shot gap: a rating in points and the
    same rating per hundred possessions gave different weights, and on pure
    noise one of them froze at a weight of +0.37 that more iterations never
    moved, while the converged answer was -0.005. A Newton step is scale
    free, so the weight is a property of the data and not of the units.
    """
    weights = [0.0, 1.0, 0.0]
    if len(samples) < minimum:
        return weights
    design = [(1.0, sample['elo_logit'], sample['shot_gap'])
              for sample in samples]
    outcomes = [sample['home_won'] for sample in samples]
    cost = deviance(weights, design, outcomes)
    for _ in range(steps):
        gradient = [0.0, 0.0, 0.0]
        hessian = [[ridge if row == column else 0.0 for column in range(3)]
                   for row in range(3)]
        for features, outcome in zip(design, outcomes):
            guess = sigmoid(sum(w * f for w, f in zip(weights, features)))
            weight = max(guess * (1 - guess), 1e-9)
            for row in range(3):
                gradient[row] += (guess - outcome) * features[row]
                for column in range(3):
                    hessian[row][column] += (weight * features[row]
                                             * features[column])
        for row in range(3):
            gradient[row] += ridge * weights[row]
        step = solve(hessian, gradient)
        if step is None:
            break
        # BACKTRACK RATHER THAN TRUST THE STEP. Where Elo's own logits are
        # overconfident against the training outcomes, a full Newton step
        # overshoots: Codex drove it to weights near 10,000,000 with the
        # training deviance going the WRONG WAY, and those weights were then
        # reported as fitted. A step is taken only if it improves the fit,
        # halved up to `HALVINGS` times, and otherwise the last weights that
        # did stand.
        improved = False
        for halving in range(HALVINGS):
            scale = 0.5 ** halving
            candidate = [w - scale * s for w, s in zip(weights, step)]
            trial = deviance(candidate, design, outcomes)
            if trial <= cost:
                moved = max(abs(scale * s) for s in step)
                weights, cost, improved = candidate, trial, True
                break
        if not improved or moved < 1e-10:
            break
    return weights


HALVINGS = 30


def deviance(weights, design, outcomes):
    """Minus twice the log likelihood: what a Newton step has to improve."""
    total = 0.0
    for features, outcome in zip(design, outcomes):
        guess = sigmoid(sum(w * f for w, f in zip(weights, features)))
        guess = min(max(guess, 1e-12), 1 - 1e-12)
        total -= (outcome * math.log(guess)
                  + (1 - outcome) * math.log(1 - guess))
    return 2 * total


def logit(probability, *, floor=1e-6):
    bounded = min(max(probability, floor), 1 - floor)
    return math.log(bounded / (1 - bounded))


def held_out(connection, seasons=None, *, ridge=RIDGE,
             held_out_from=HELD_OUT_FROM):
    """Fit before a cutoff, score after it, against Elo on the same games.

    The comparison is the point. Elo's expectation comes from `elo.replay`
    over the archive's own games, so the baseline is the model this project
    already publishes rather than a coin.
    """
    # The cutoff is settled FIRST, off the dates alone, so that everything
    # fitted afterwards -- the shooting rates included -- sees only the games
    # before it.
    dated, _ = sides_of_games(connection, seasons)
    cutoff = cutoff_date((row['start_date'] for row in dated), held_out_from)
    if cutoff is None:
        return None
    rows, measured = sides_of_games(connection, seasons, cutoff=cutoff)
    if not rows:
        return None
    before = [row for row in rows if (row['start_date'] or '') <= cutoff]
    after = [row for row in rows if (row['start_date'] or '') > cutoff]
    model = fit(before, ridge=ridge)
    table = ratings(model)

    elo_rows = elo_expectations(connection)
    samples = blend_samples(rows, elo_rows, table, cutoff)
    weights = fit_blend(samples['train'])
    blend_fitted = len(samples['train']) >= MIN_BLEND_SAMPLES
    scored = []
    for sample in samples['test']:
        blended = sigmoid(weights[0] + weights[1] * sample['elo_logit']
                          + weights[2] * sample['shot_gap'])
        scored.append({'counted': 1, 'home_expected': blended,
                       'home_points': sample['home_won'],
                       'away_points': 0.0})
    elo_only = [{'counted': 1, 'home_expected': sample['elo_expected'],
                 'home_points': sample['home_won'], 'away_points': 0.0}
                for sample in samples['test']]
    difference = paired_difference(
        [(sample['elo_expected'] - sample['home_won']) ** 2
         - (row['home_expected'] - sample['home_won']) ** 2
         for sample, row in zip(samples['test'], scored)])
    return {
        'seasons': sorted(seasons) if seasons else None,
        'shots': measured['shots'],
        'shots_fitting_the_rates': measured['shots_fitting_the_rates'],
        'geometry_holds': measured['geometry']['holds'],
        'scores_hold': measured['scores']['holds'],
        'sides': len(rows),
        'cutoff': cutoff,
        'fitted_on': len(before),
        'scored_on': len(after),
        'teams': len(table),
        'model': model,
        'ratings': table,
        'fit_spread_in_sample': residual_spread(model, before),
        'fit_spread_held_out': residual_spread(model, after),
        'blend_weights': weights,
        'blend_fitted': blend_fitted,
        'blend_trained_on': len(samples['train']),
        'games_scored': len(scored),
        'brier_elo': elo.brier(elo_only) if elo_only else None,
        'brier_with_shots': elo.brier(scored) if scored else None,
        # THE SIGN OF A BRIER DIFFERENCE IS NOT A RESULT. The two models
        # score the SAME games, so the improvement is a paired measurement
        # and has a standard error that can be computed rather than waved
        # at. Reported with it, so "it beats Elo" is a number and not a
        # direction.
        'improvement': difference['mean'],
        'improvement_error': difference['error'],
        'improvement_t': difference['t'],
        'improvement_games_better': difference['better'],
        'improvement_games_worse': difference['worse'],
        'improvement_sign_z': difference['sign_z'],
    }


def paired_difference(differences):
    """The mean per-game Brier gain, its standard error and its t.

    Paired because both models score the SAME games: the variance that
    matters is the variance of the per-game DIFFERENCE, which is far smaller
    than the variance of either model's Brier and is the only one that
    answers 'is this better'.
    """
    count = len(differences)
    if count < 2:
        return {'mean': None, 'error': None, 't': None,
                'better': sum(1 for value in differences if value > 0)}
    mean = sum(differences) / count
    variance = sum((value - mean) ** 2 for value in differences) / (count - 1)
    error = math.sqrt(variance / count)
    better = sum(1 for value in differences if value > 0)
    worse = sum(1 for value in differences if value < 0)
    return {
        'mean': mean,
        'error': error,
        't': mean / error if error else None,
        'better': better,
        'worse': worse,
        # THE MEAN GAIN AND THE CONSISTENCY ARE DIFFERENT QUESTIONS, and on
        # this season they gave different answers: the mean was 1.9 standard
        # errors (under the bar) while the rating improved 336 of 524 games,
        # which is 6.5 standard errors on a coin. A Brier mean is dragged by
        # a handful of games the blend got badly wrong; the sign test asks
        # whether it helps MORE OFTEN, which a few bad nights cannot fake.
        # Reported beside it, never instead of it.
        'sign_z': sign_z(better, worse),
    }


def sign_z(better, worse):
    """How far from a coin the won-lost split is, in standard errors.

    Ties are excluded rather than split, because a game both models scored
    identically is evidence about neither.
    """
    decided = better + worse
    if decided < 2:
        return None
    return (better - decided / 2) / math.sqrt(decided * 0.25)


def blend_samples(rows, elo_rows, table, cutoff):
    """One sample a game, split by the cutoff, for the comparison with Elo.

    The sample is taken from the side the archive calls home -- NOT from the
    side with home ADVANTAGE, which at a neutral site is neither of them.
    Selecting on advantage dropped every neutral game, which is most of
    March. Found by Codex on PR #276.
    """
    samples = {'train': [], 'test': []}
    for row in rows:
        if row['designated_home'] != 1:
            continue
        elo_row = elo_rows.get(row['game_key'])
        if elo_row is None or not elo_row['counted']:
            continue
        gap = (table.get(row['team_key'], 0.0)
               - table.get(row['opponent_key'], 0.0))
        sample = {'game_key': row['game_key'],
                  'elo_expected': elo_row['home_expected'],
                  'elo_logit': logit(elo_row['home_expected']),
                  'shot_gap': gap,
                  'home_won': 1.0 if elo_row['home_points']
                  > elo_row['away_points'] else 0.0}
        where = 'train' if (row['start_date'] or '') <= cutoff else 'test'
        samples[where].append(sample)
    return samples


def elo_expectations(connection):
    """Elo's own pregame expectation for every game, by game key."""
    from .build_ratings import load_config
    from .fit_elo import load_games
    games = load_games(connection)
    # `load_config` returns the WHOLE payload and `replay` wants the fitted
    # `elo` section of it, as `build_ratings.build` does. Handing it the
    # payload raised KeyError: 'k' on the real archive (run 48391884675)
    # after the collection had already taken an hour, and no test caught it
    # because nothing drove this function -- the same shape of miss as the
    # two src/nfl modules that reached main with a broken main().
    rows, _ = elo.replay(games, load_config()['elo'])
    return {row['game_key']: row for row in rows}


def render(measured):
    if measured is None:
        return ('\nNo game had both sides\' shots and a final score, so no '
                'rating can be fitted.\n')
    lines = ['', '### A rating from what the shots were worth', '']
    if not (measured['geometry_holds'] and measured['scores_hold']):
        lines += ['**The shot measurement did not pass its own checks, so '
                  'nothing below is usable.**', '']
    lines += [
        f"{measured['sides']} game sides over {measured['teams']} teams, "
        f"fitted on {measured['fitted_on']} up to {measured['cutoff']} and "
        f"scored on {measured['scored_on']} after it.",
        '',
        f"The shooting rates behind those values were themselves fitted on "
        f"the {measured.get('shots_fitting_the_rates', 0)} shots up to the "
        f"cutoff, out of {measured['shots']} in all, so what a shot was "
        'worth does not depend on how the scored games turned out.',
        '',
        f"The fit is {measured['fit_spread_in_sample']:.2f} points out per "
        'side in sample and '
        f"{measured['fit_spread_held_out']:.2f} out of sample, on a home "
        f"advantage of {measured['model']['home']:+.2f} points of shot "
        f"value and a mean of {measured['model']['mean']:.1f}.",
        '',
    ]
    table = measured['ratings']
    ranked = sorted(table.items(), key=lambda pair: -pair[1])
    lines += ['| rank | team | rating | games |', '| --- | --- | --- | --- |']
    for rank, (team, value) in enumerate(ranked[:10], start=1):
        lines.append(f"| {rank} | {team} | {value:+.2f} | "
                     f"{measured['model']['games'].get(team, 0)} |")
    lines.append('')
    if not measured.get('blend_fitted', True):
        lines += [
            f"Only {measured.get('blend_trained_on', 0)} training games had "
            'both an Elo expectation and a shot rating, under the '
            f'{MIN_BLEND_SAMPLES} this fit requires, so the blend was not '
            'fitted and fell back on Elo. Nothing below is a measurement of '
            'what the shots add.',
            '',
        ]
    if measured['brier_elo'] is None or not measured['games_scored']:
        lines += ['No held-out game could be scored against Elo, so whether '
                  'this adds anything is still unmeasured.', '']
        return '\n'.join(lines)
    elo_brier = measured['brier_elo']
    both = measured['brier_with_shots']
    # THE SIGN ALONE IS NOT THE VERDICT. Both models score the same games, so
    # the improvement is paired and carries a standard error; an improvement
    # inside it is a coin landing the right way up, not a better model.
    error = measured.get('improvement_error')
    ratio = measured.get('improvement_t')
    sign = measured.get('improvement_sign_z')
    if both >= elo_brier:
        verdict = '**and it does NOT beat Elo alone**'
    elif ratio is not None and abs(ratio) >= CONFIDENT_T:
        verdict = '**and it beats Elo alone**'
    else:
        verdict = ('**and it is AHEAD BY LESS THAN THE ERROR ON THE MEAN '
                   'GAIN**, so on that measure it is not yet better')
    lines += [
        f"Over {measured['games_scored']} held-out games Elo alone scores a "
        f"Brier of {elo_brier:.5f} and Elo plus this rating "
        f"{both:.5f}: a gain of {elo_brier - both:+.5f}"
        + (f" +/- {error:.5f}, {ratio:+.1f} standard errors"
           if error else '')
        + f", {verdict}. The blend's weight on the shot gap is "
        f"{measured['blend_weights'][2]:+.4f}; a "
        'weight near zero means the fit found nothing in it that Elo did '
        'not already have.',
        '',
        'The error is PAIRED -- both models score the same games, so what '
        'matters is the spread of the per-game difference, not the spread '
        'of either Brier. An improvement smaller than '
        f'{CONFIDENT_T:.0f} standard errors is reported as not yet better, '
        'whatever its sign.',
        '',
        'The weights were fitted on the games BEFORE the cutoff and the '
        'Brier is on the games after, so this is a held-out comparison and '
        'not a fit reported on itself.',
        '',
    ]
    # HOW OFTEN IT HELPS IS A DIFFERENT QUESTION FROM HOW MUCH, and the two
    # can disagree: a Brier mean is dragged by a handful of games the blend
    # got badly wrong, while the sign test asks whether it is right more
    # often, which a few bad nights cannot fake. Both, always.
    if sign is not None:
        decided = (measured['improvement_games_better']
                   + measured['improvement_games_worse'])
        lines += [
            f"It is the better of the two on "
            f"{measured['improvement_games_better']} of the {decided} games "
            f"the two disagreed about, which is {sign:+.1f} standard errors "
            'from a coin. How OFTEN it helps is a different question from '
            'how MUCH, and the two can disagree: a mean gain is dragged by '
            'a few games the blend got badly wrong, where this cannot be. '
            + ('Both are over the bar here.'
               if ratio is not None and abs(ratio) >= CONFIDENT_T
               and abs(sign) >= CONFIDENT_T else
               'They do NOT agree here, and that is the finding: read them '
               'together, not one of them.'
               if abs(sign) >= CONFIDENT_T else
               'Neither is over the bar.'),
            '',
        ]
    return '\n'.join(lines)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--season', type=int, action='append', default=None)
    parser.add_argument('--db', default=None)
    parser.add_argument('--ridge', type=float, default=RIDGE)
    parser.add_argument('--held-out-from', type=float, default=HELD_OUT_FROM)
    parser.add_argument('--report', default=None)
    args = parser.parse_args(argv)
    connection = connect(args.db)
    measured = held_out(connection, args.season, ridge=args.ridge,
                        held_out_from=args.held_out_from)
    print(render(measured))
    if args.report and measured is not None:
        path = Path(args.report)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(
            {key: value for key, value in measured.items()
             if key != 'model'} | {'home': measured['model']['home'],
                                   'mean': measured['model']['mean']},
            indent=2, sort_keys=True))
    if measured is None:
        return 0
    if not (measured['geometry_holds'] and measured['scores_hold']):
        print('::error::the shot measurement failed its own checks, so this '
              'rating is not usable')
        return 1
    return 0


if __name__ == '__main__':
    sys.exit(main())
