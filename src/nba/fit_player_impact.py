"""Fit the box-score model that estimates a grade, and measure it.

`src/nba/player_impact.py` evaluates two linear models to fill the seasons
ESPN publishes no net points for. This fits them, against ESPN's own
per-game grades, and writes `config/nba_player_impact.json`.

**A PERSON RUNS THIS AND COMMITS THE RESULT.** The refresh does not: a
pipeline that refitted on a schedule would change what every historical
rating means on a night nobody was watching, which is the rule the club
model already follows (`src/nba/fit_elo.py`).

THE MEASUREMENT IS A WHOLE HELD-OUT SEASON, NOT A SPLIT OF ROWS. Two
appearances of the same player in the same season are nearly the same
observation, so a random split would train on a man and then test on him
and report an accuracy nobody can have. Each season in turn is held out,
the other eight are fitted, and the held-out season is scored.

AND WHAT IS SCORED IS THE RATING, NOT THE GRADE. One game's grade is mostly
noise and so is a prediction of it; the replay's half-life is what averages
it. So the score is: estimate every appearance of the held-out season,
replay them exactly as the pipeline would, and compare the rating each man
ends the season on with the rating ESPN's own grades give him.

Measured 2026-12-02 (`--report`):

| features | rating r | RMSE, impact |
| --- | --- | --- |
| box and plus/minus | 0.87 - 0.93 (2018-19 0.75) | 1.5 - 2.4 |
| box alone | 0.70 - 0.84 | 1.9 - 3.6 |

A FORM-BASED VARIANT WAS TRIED AND IS WORSE. Features built from the man's
season to date, instead of the single game, scored r = 0.80 against 0.93:
the expanding average is dominated by its own first few games, which is
exactly where the replay's weight is still small, and it flattens the
minutes variation the per-game fit reads. The per-game line wins, measured.
"""

import argparse
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

from . import player_elo, player_impact
from .store import connect

# The ridge penalty, in the units of the standardised features. Measured on
# the held-out seasons: 50 and 500 score within 0.002 of each other and 0
# loses 0.01, so this is a plateau rather than a tuned point, and the middle
# of it is the honest choice.
LAMBDA = 50.0

# The seasons ESPN's own grades cover, which is what there is to fit on.
# Read from the table rather than written down, so a season added by a
# refresh is fitted on without anybody editing this.
TARGETS = ('offense', 'defense')


def training_rows(connection):
    """Every measured appearance, with its grade and its box-score line.

    Only rows whose grade is ESPN's: an estimate fitted on estimates would
    be fitting on its own output.
    """
    columns = ', '.join(f'pg.{one}' for one in player_impact.BOX_COLUMNS)
    rows = connection.execute(
        'SELECT n.season, n.person_key, n.game_key, g.game_date, '
        '       g.tipoff_utc, '
        '       n.offense_net_points, n.defense_net_points, '
        '       n.offense_team_possessions, n.defense_team_possessions, '
        '       pg.minutes, pg.plus_minus, pg.started, ' + columns + ' '
        'FROM player_net_points n '
        'JOIN person_game pg ON pg.person_key = n.person_key '
        '                   AND pg.game_key = n.game_key '
        'JOIN game g ON g.game_key = n.game_key '
        'WHERE n.evidence = ? AND n.played = 1 AND pg.minutes > 0 '
        '  AND n.offense_team_possessions > 0 '
        '  AND n.defense_team_possessions > 0 '
        'ORDER BY g.game_date, COALESCE(g.tipoff_utc, \'\'), n.game_key, '
        '         n.person_key', (player_impact.MEASURED,))
    return [dict(row) for row in rows]


def rates(row):
    """The two grades of one appearance, per 100 possessions."""
    return (100.0 * row['offense_net_points'] / row['offense_team_possessions'],
            100.0 * row['defense_net_points'] / row['defense_team_possessions'])


def solve(design, targets, lam):
    """Ridge regression by the normal equations, standardised.

    (X'X + lam I) w = X'y on centred and scaled columns, then unscaled, so
    the penalty means the same thing for a per-36 point rate and a minutes
    count. The intercept is not penalised -- it is the league average grade,
    and shrinking it toward zero would shrink every estimate toward a
    number that is not the average of anything.

    Written out rather than taken from a library because this repository
    has no numpy and one 17-column solve does not justify adding it. The
    arithmetic is Gauss-Jordan with partial pivoting, which is stable
    enough for a well-conditioned 18x18 and refuses rather than guesses
    when it is not.
    """
    width = len(design[0])
    count = len(design)
    means = [sum(row[i] for row in design) / count for i in range(width)]
    spreads = []
    for i in range(width):
        variance = sum((row[i] - means[i]) ** 2 for row in design) / count
        spreads.append(variance ** 0.5 or 1.0)
    centre = sum(targets) / count

    # The normal equations on the standardised design.
    gram = [[0.0] * width for _ in range(width)]
    moment = [0.0] * width
    for row, value in zip(design, targets):
        scaled = [(row[i] - means[i]) / spreads[i] for i in range(width)]
        shifted = value - centre
        for i in range(width):
            moment[i] += scaled[i] * shifted
            for j in range(i, width):
                gram[i][j] += scaled[i] * scaled[j]
    for i in range(width):
        gram[i][i] += lam
        for j in range(i):
            gram[i][j] = gram[j][i]

    weights = _gauss(gram, moment)
    coefficients = [weights[i] / spreads[i] for i in range(width)]
    intercept = centre - sum(coefficients[i] * means[i] for i in range(width))
    return coefficients, intercept


def _gauss(matrix, vector):
    """Solve a dense system, pivoting on the largest row."""
    size = len(vector)
    rows = [list(matrix[i]) + [vector[i]] for i in range(size)]
    for column in range(size):
        pivot = max(range(column, size), key=lambda i: abs(rows[i][column]))
        if abs(rows[pivot][column]) < 1e-12:
            raise player_impact.PlayerImpactError(
                'the features are collinear at column %d; the fit would be '
                'arbitrary rather than wrong, so it is refused' % column)
        rows[column], rows[pivot] = rows[pivot], rows[column]
        divisor = rows[column][column]
        rows[column] = [one / divisor for one in rows[column]]
        for other in range(size):
            if other == column:
                continue
            factor = rows[other][column]
            if factor:
                rows[other] = [one - factor * two
                               for one, two in zip(rows[other], rows[column])]
    return [rows[i][size] for i in range(size)]


def fit(rows, *, with_plus_minus, lam=LAMBDA, exclude=()):
    """One model from these appearances, both halves of the grade."""
    kept = [row for row in rows if row['season'] not in set(exclude)]
    if with_plus_minus:
        kept = [row for row in kept if row['plus_minus'] is not None]
    if not kept:
        raise player_impact.PlayerImpactError('no appearances to fit on')
    design = [player_impact.features(row, with_plus_minus) for row in kept]
    model = {'features': list(player_impact.feature_names(with_plus_minus)),
             'appearances': len(kept), 'lambda': lam}
    for name, index in zip(TARGETS, (0, 1)):
        targets = [rates(row)[index] for row in kept]
        coefficients, intercept = solve(design, targets, lam)
        model[name] = {'coefficients': coefficients, 'intercept': intercept}
    return model


def _replayed(rows, grades):
    """The rating each man ends a season on, from one set of grades.

    `grades` is (offence per 100, defence per 100) a row, in `rows` order.
    The rows are replayed exactly as the pipeline replays them, so what is
    compared is a rating and not a regression residual.
    """
    walk = []
    for row, (offense, defense) in zip(rows, grades):
        walk.append({
            'person_key': row['person_key'], 'game_key': row['game_key'],
            'season': row['season'],
            'game_date': row['game_date'],
            'offense_net_points':
                offense * row['offense_team_possessions'] / 100.0,
            'defense_net_points':
                defense * row['defense_team_possessions'] / 100.0,
            'offense_team_possessions': row['offense_team_possessions'],
            'defense_team_possessions': row['defense_team_possessions'],
        })
    records, _ = player_elo.replay(walk)
    ending = {}
    for record in records:
        ending[record['person_key']] = record['postgame_impact']
    return ending


def _correlation(one, other):
    count = len(one)
    if count < 2:
        return None
    mean, mean_other = sum(one) / count, sum(other) / count
    cov = sum((a - mean) * (b - mean_other) for a, b in zip(one, other))
    spread = sum((a - mean) ** 2 for a in one) ** 0.5
    spread_other = sum((b - mean_other) ** 2 for b in other) ** 0.5
    if not spread or not spread_other:
        return None
    return cov / (spread * spread_other)


#: Public name for the same function, for a measurement outside this module.
correlation = _correlation


def score_season(rows, season, *, with_plus_minus, lam=LAMBDA):
    """Hold a season out, fit on the rest, and score the RATING."""
    held = [row for row in rows if row['season'] == season]
    if with_plus_minus:
        held = [row for row in held if row['plus_minus'] is not None]
    if not held:
        return None
    model = fit(rows, with_plus_minus=with_plus_minus, lam=lam,
                exclude=(season,))
    guessed = []
    for row in held:
        values = player_impact.features(row, with_plus_minus)
        guessed.append((
            player_impact.predict(model['offense']['coefficients'],
                                  model['offense']['intercept'], values),
            player_impact.predict(model['defense']['coefficients'],
                                  model['defense']['intercept'], values)))
    truth = _replayed(held, [rates(row) for row in held])
    guess = _replayed(held, guessed)
    people = [one for one in truth if one in guess]
    measured = [truth[one] for one in people]
    estimated = [guess[one] for one in people]
    errors = [a - b for a, b in zip(measured, estimated)]
    return {
        'season': int(season),
        'people': len(people),
        'appearances': len(held),
        'rating_correlation': _correlation(measured, estimated),
        'rating_rmse_impact': (sum(one ** 2 for one in errors)
                               / len(errors)) ** 0.5 if errors else None,
        'measured_rating_spread': (
            sum((one - sum(measured) / len(measured)) ** 2
                for one in measured) / len(measured)) ** 0.5
            if measured else None,
    }


def validate(rows, *, lam=LAMBDA):
    """Every season held out in turn, for both models."""
    seasons = sorted({row['season'] for row in rows})
    report = {}
    for name, with_plus_minus in (('with_plus_minus', True),
                                  ('box_only', False)):
        scores = [score_season(rows, season, with_plus_minus=with_plus_minus,
                               lam=lam)
                  for season in seasons]
        report[name] = [one for one in scores if one]
    return report


def configuration(rows, *, lam=LAMBDA, now=None, first_measured=None,
                  first_plus_minus=2009):
    """The config `player_impact.load` reads, with its own measurement in it."""
    stamp = (now or datetime.now(timezone.utc)).isoformat()
    measured = sorted({row['season'] for row in rows})
    return {
        'fitted_on': stamp,
        'source': 'espn-analytics-net-points',
        'first_measured_season': int(first_measured or (measured[0]
                                                        if measured else 2019)),
        # The feed carries a plus/minus for every appearance from 2008-09
        # and for none before it, which is what splits the two models.
        'first_plus_minus_season': int(first_plus_minus),
        'fit_seasons': measured,
        'models': {
            'with_plus_minus': fit(rows, with_plus_minus=True, lam=lam),
            'box_only': fit(rows, with_plus_minus=False, lam=lam),
        },
        'validation': validate(rows, lam=lam),
    }


def render(config):
    lines = ['Fitted on %d seasons: %s'
             % (len(config['fit_seasons']),
                ', '.join(str(one) for one in config['fit_seasons'])),
             '',
             '| model | season | people | rating r | RMSE impact | spread |',
             '| --- | --- | --- | --- | --- | --- |']
    for name, scores in config['validation'].items():
        for score in scores:
            lines.append('| %s | %d | %d | %.3f | %.2f | %.2f |'
                         % (name, score['season'], score['people'],
                            score['rating_correlation'] or 0.0,
                            score['rating_rmse_impact'] or 0.0,
                            score['measured_rating_spread'] or 0.0))
    return '\n'.join(lines)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--db', default=None)
    parser.add_argument('--out', default=str(player_impact.DEFAULT_CONFIG))
    parser.add_argument('--lambda', dest='lam', type=float, default=LAMBDA)
    parser.add_argument('--dry-run', action='store_true',
                        help='measure and print, writing nothing')
    args = parser.parse_args(argv)
    connection = connect(args.db)
    try:
        rows = training_rows(connection)
    finally:
        connection.close()
    if not rows:
        print('No measured grades are stored, so there is nothing to fit '
              'against. Run python -m src.nba.net_points first.')
        return 1
    config = configuration(rows, lam=args.lam)
    print('%d measured appearances' % len(rows))
    print(render(config))
    if not args.dry_run:
        Path(args.out).write_text(json.dumps(config, indent=2, sort_keys=True)
                                  + '\n', encoding='utf-8')
        print('\nWrote %s' % args.out)
    return 0


if __name__ == '__main__':
    sys.exit(main())
