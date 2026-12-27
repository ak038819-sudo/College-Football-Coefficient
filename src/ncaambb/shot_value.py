"""Expected points from where a shot was taken: our own number, not ESPN's.

WHY THIS EXISTS, AND WHY IT IS THE FIRST THING BUILT ON THE PLAYS. Austin's
call of 2026-12-09 is that ESPN's play-by-play may go into our ratings and
nowhere else. So the layer above the plays has to be a MEASUREMENT of ours:
the plays are read, a number we computed is kept, and their rows are not
published.

WHAT IT MEASURES. How often a shot from a given distance is made, counted
over the archive rather than assumed, and then what a side's shots in one
game were WORTH at those rates. The difference between what a side's shots
were worth and what it actually scored from them separates a team that
generated good shots from a team that had a hot night -- which is the same
distinction football's xSRDiff draws, and nothing CBBD sells us can draw it
at all, because it publishes no plays.

THE GEOMETRY IS CHECKED, NOT ASSUMED. ESPN's `coordinate` is undocumented.
The hoop is taken to be at `HOOP` on whichever end is nearer, and whether
that is right is MEASURED: three-point attempts have to come out further
than two-point attempts, and a shot distance has to land inside
`PLAUSIBLE_FEET`. A fit whose geometry fails those checks reports the failure
instead of quietly rating teams off nonsense.

FREE THROWS CARRY NO LOCATION. They are a shooting play with one point
attempted and ESPN's placeholder coordinate, so they are their own band with
no distance, and a made share measured like any other.
"""

from __future__ import annotations

import argparse
import json
import math
import sys
from pathlib import Path

from .store import connect

# ESPN's basketball grid, measured against the three-point line below rather
# than taken on trust: x across the court, y along it, in feet, with a hoop
# near each end. Only the distance matters here, so the near-end hoop is used
# and the far end is mirrored.
COURT_WIDTH_FEET = 50.0
COURT_LENGTH_FEET = 94.0
HOOP_ACROSS = COURT_WIDTH_FEET / 2
HOOP_ALONG = 5.25
# A shot taken 70 feet out happens; a COORDINATE 70 feet out on every shot
# means the grid is not what this module thinks it is. The check is on the
# distribution, not on one heave: see `geometry_check`.
PLAUSIBLE_FEET = 47.0
# Distance bands. Narrow near the rim, where the made share falls off
# fastest, and wide outside, where there are fewer shots.
BAND_EDGES = (0.0, 4.0, 10.0, 16.0, 22.0, 27.0, PLAUSIBLE_FEET)
FREE_THROW_BAND = 'free throw'
# Under this many attempts a band's made share is noise, so it is pooled with
# every other band of the same point value rather than published as a rate.
MIN_ATTEMPTS = 100


def distance_feet(across, along):
    """Feet from the nearer hoop, or None where the feed sent no location."""
    if across is None or along is None:
        return None
    near = math.hypot(across - HOOP_ACROSS, along - HOOP_ALONG)
    far = math.hypot(across - HOOP_ACROSS, COURT_LENGTH_FEET - HOOP_ALONG
                     - along)
    return min(near, far)


def band_of(points_attempted, distance):
    """The band a shot belongs to: its distance, or the free-throw band."""
    if points_attempted == 1:
        return FREE_THROW_BAND
    if distance is None:
        return 'no location'
    for low, high in zip(BAND_EDGES, BAND_EDGES[1:]):
        if low <= distance < high:
            return f'{low:.0f}-{high:.0f} ft'
    return f'over {BAND_EDGES[-1]:.0f} ft'


def shots(connection, seasons=None):
    """Every stored shot, as (season, game, side, points attempted, made,
    distance). Read-only: this module never writes to `game_play`."""
    query = ('SELECT g.season AS season, p.game_key AS game_key,'
             ' g.start_date_utc AS start_date,'
             ' p.team_key AS team_key, p.espn_team_id AS espn_team_id,'
             ' p.points_attempted AS attempted, p.scoring AS scoring,'
             ' p.shot_x AS shot_x, p.shot_y AS shot_y'
             ' FROM game_play p JOIN game g ON g.game_key = p.game_key'
             ' WHERE p.shooting = 1')
    parameters = []
    if seasons:
        query += (' AND g.season IN (%s)'
                  % ','.join('?' for _ in seasons))
        parameters = list(seasons)
    rows = []
    for row in connection.execute(query + ' ORDER BY p.game_key, p.sequence',
                                  parameters):
        attempted = row['attempted']
        if not attempted:
            # A shooting play the feed gave no point value is not a shot we
            # can value. Counted as unusable rather than guessed at.
            rows.append({'season': row['season'], 'game_key': row['game_key'],
                         'start_date': row['start_date'],
                         'team_key': row['team_key'],
                         'espn_team_id': row['espn_team_id'],
                         'attempted': None, 'made': None, 'distance': None,
                         'band': 'no point value'})
            continue
        rows.append({
            'season': row['season'],
            'game_key': row['game_key'],
            'start_date': row['start_date'],
            'team_key': row['team_key'],
            'espn_team_id': row['espn_team_id'],
            'attempted': attempted,
            # A MAKE IS `scoring`, NOT `score_value`. ESPN's `scoreValue`
            # is the value of the shot ATTEMPTED and it is sent on a miss
            # too, so reading it as points scored made every one of 9,862
            # measured shots a make and every band 100% (run 48331750965).
            # `scoringPlay` is the field that says the score changed.
            'made': bool(row['scoring']),
            'distance': distance_feet(row['shot_x'], row['shot_y']),
            'band': band_of(attempted,
                            distance_feet(row['shot_x'], row['shot_y'])),
        })
    return rows


def finals(connection, seasons=None):
    """The archive's own final score for each game, by side.

    This is the corroboration the whole layer rests on: every point in
    basketball comes from a shot or a free throw, so the points this module
    attributes to a side have to add up to the score the archive already
    holds. They did not, and that is how the `score_value` mistake above was
    caught.
    """
    query = ('SELECT game_key, home_team_key, away_team_key, home_points,'
             ' away_points FROM game WHERE home_points IS NOT NULL'
             ' AND away_points IS NOT NULL')
    parameters = []
    if seasons:
        query += ' AND season IN (%s)' % ','.join('?' for _ in seasons)
        parameters = list(seasons)
    scores = {}
    for row in connection.execute(query, parameters):
        sides = {}
        if row['home_team_key']:
            sides[row['home_team_key']] = row['home_points']
        if row['away_team_key']:
            sides[row['away_team_key']] = row['away_points']
        scores[row['game_key']] = sides
    return scores


def score_check(games, scores):
    """Whether the points this layer attributes match the archive's scores.

    Only a side the archive carries AND whose game has a stored final score
    can be checked. A game whose plays were collected in part would differ,
    so the share that match is reported rather than asserted.
    """
    # EVERY SIDE OF EVERY GAME THIS LAYER TOUCHED, not every side it happens
    # to hold a row for. Checking only the rows meant a side whose shots were
    # never stored at all was not checked, so the one failure that matters
    # most -- a side missing from the archive entirely -- passed in silence
    # while the sides around it agreed. Measured over 2025-26
    # (run 48391884675), the furthest-out side was 0 attributed against 102
    # on record, which is this case and not a misread.
    attributed = {}
    for row in games:
        if row['team_key'] is None:
            continue
        attributed[(row['game_key'], row['team_key'])] = row['points']
    touched = {row['game_key'] for row in games}
    checked = matched = nothing_attributed = 0
    worst = None
    worst_read = None
    for game_key in sorted(touched):
        for side, expected in sorted(scores.get(game_key, {}).items()):
            points = attributed.get((game_key, side))
            held = points is not None
            points = points or 0
            checked += 1
            difference = points - expected
            if difference == 0:
                matched += 1
            elif not points:
                nothing_attributed += 1
            entry = {'game_key': game_key, 'side': side,
                     'attributed': points, 'archive': expected,
                     'difference': difference,
                     'shots_held': held}
            if worst is None or abs(difference) > abs(worst['difference']):
                worst = entry
            # The furthest out of the sides whose shots this archive DOES
            # hold. That is the number that says whether a shot was READ
            # right, and a side holding nothing would otherwise dwarf it.
            if points and (worst_read is None
                           or abs(difference)
                           > abs(worst_read['difference'])):
                worst_read = entry
    return {
        'sides_checked': checked,
        'sides_matching': matched,
        'matching_share': matched / checked if checked else None,
        'sides_with_nothing_attributed': nothing_attributed,
        # The furthest out of the sides we did store shots for. This is the
        # number that says whether a shot was READ right.
        'worst_read': worst_read,
        'worst': worst,
        # Nothing to check is not a pass. A run that checked no side says so,
        # and the caller does not get to read silence as agreement.
        'holds': bool(checked) and matched / checked >= 0.9,
    }


def fit(rows):
    """The made share of each (points attempted, band), over these shots.

    A band under MIN_ATTEMPTS is not given its own rate: it falls back to the
    pooled rate for its point value, and the fallback is recorded so a reader
    can see which bands were measured and which were borrowed.
    """
    tally, pooled = {}, {}
    for row in rows:
        if row['attempted'] is None:
            continue
        key = (row['attempted'], row['band'])
        made, attempts = tally.get(key, (0, 0))
        tally[key] = (made + bool(row['made']), attempts + 1)
        made, attempts = pooled.get(row['attempted'], (0, 0))
        pooled[row['attempted']] = (made + bool(row['made']), attempts + 1)
    rates, borrowed = {}, []
    for key, (made, attempts) in sorted(tally.items()):
        if attempts >= MIN_ATTEMPTS:
            rates[key] = made / attempts
        else:
            total_made, total = pooled[key[0]]
            rates[key] = total_made / total if total else 0.0
            borrowed.append(key)
    return {
        'rates': rates,
        'attempts': {key: value[1] for key, value in sorted(tally.items())},
        'pooled': {points: (made / attempts if attempts else 0.0)
                   for points, (made, attempts) in sorted(pooled.items())},
        'borrowed_bands': borrowed,
        'shots_fitted': sum(value[1] for value in tally.values()),
        'min_attempts': MIN_ATTEMPTS,
    }


def geometry_check(rows):
    """Whether the coordinates mean what this module thinks they mean.

    Two measurements, both of which a wrong grid fails: a three-point attempt
    must come out further than a two-point attempt, and nearly every located
    shot must land inside the court. Returns the numbers either way -- this
    reports, it does not raise, because the caller decides whether to go on.
    """
    twos = [row['distance'] for row in rows
            if row['attempted'] == 2 and row['distance'] is not None]
    threes = [row['distance'] for row in rows
              if row['attempted'] == 3 and row['distance'] is not None]
    located = [row['distance'] for row in rows if row['distance'] is not None]
    inside = sum(1 for value in located if value <= PLAUSIBLE_FEET)
    median_two = median(twos)
    median_three = median(threes)
    return {
        'twos': len(twos),
        'threes': len(threes),
        'median_two_feet': median_two,
        'median_three_feet': median_three,
        'threes_are_further': (median_two is not None
                               and median_three is not None
                               and median_three > median_two),
        'located': len(located),
        'inside_the_court': inside,
        'inside_share': inside / len(located) if located else None,
        'holds': bool(located) and (
            median_two is not None and median_three is not None
            and median_three > median_two
            and inside / len(located) > 0.99),
    }


def median(values):
    if not values:
        return None
    ordered = sorted(values)
    middle = len(ordered) // 2
    if len(ordered) % 2:
        return ordered[middle]
    return (ordered[middle - 1] + ordered[middle]) / 2


def expected_points(row, rates, pooled):
    """What one shot was worth at the measured rates."""
    if row['attempted'] is None:
        return None
    rate = rates.get((row['attempted'], row['band']))
    if rate is None:
        rate = pooled.get(row['attempted'], 0.0)
    return rate * row['attempted']


def per_game(rows, model):
    """Each side of each game: shots, what they were worth, what they scored.

    The side is our team key where the archive carries it, and the ESPN id
    where it does not, so a non-Division-I opponent is visible rather than
    silently merged into one bucket.
    """
    rates, pooled = model['rates'], model['pooled']
    sides = {}
    for row in rows:
        side = row['team_key'] or (f"espn:{row['espn_team_id']}"
                                   if row['espn_team_id'] is not None
                                   else 'unknown')
        key = (row['season'], row['game_key'], side)
        entry = sides.setdefault(key, {
            'season': row['season'], 'game_key': row['game_key'],
            'side': side, 'team_key': row['team_key'],
            'shots': 0, 'unusable': 0, 'located': 0,
            'expected_points': 0.0, 'points': 0})
        entry['shots'] += 1
        value = expected_points(row, rates, pooled)
        if value is None:
            entry['unusable'] += 1
            continue
        if row['distance'] is not None:
            entry['located'] += 1
        entry['expected_points'] += value
        entry['points'] += row['attempted'] if row['made'] else 0
    for entry in sides.values():
        entry['over_expectation'] = (entry['points']
                                     - entry['expected_points'])
    return [sides[key] for key in sorted(sides)]


def summarize(connection, seasons=None):
    """The whole measurement: the geometry check, the fit, the per-game rows."""
    rows = shots(connection, seasons)
    model = fit(rows)
    games = per_game(rows, model)
    return {
        'seasons': sorted(seasons) if seasons else None,
        'shots': len(rows),
        'geometry': geometry_check(rows),
        'model': model,
        'games': games,
        'scores': score_check(games, finals(connection, seasons)),
    }


def render(measured):
    """The measurement as lines a person reads in a job log."""
    geometry = measured['geometry']
    model = measured['model']
    lines = ['', '### What a shot was worth, measured', '']
    if not measured['shots']:
        return '\n'.join(lines + ['No stored shots, so nothing to measure.',
                                  ''])
    lines += [
        f"{measured['shots']} stored shots over "
        f"{len({row['game_key'] for row in measured['games']})} games.",
        '',
    ]
    if geometry['holds']:
        lines += [
            "**ESPN's grid reads as feet, and the check holds**: a two-point "
            f"attempt comes from {geometry['median_two_feet']:.1f} ft and a "
            f"three from {geometry['median_three_feet']:.1f} ft at the "
            f"median, and {100 * geometry['inside_share']:.1f}% of located "
            'shots land inside the court.',
            '',
        ]
    else:
        lines += [
            "**THE GEOMETRY CHECK FAILED, so these rates are not usable.** "
            f"Two-point attempts median {geometry['median_two_feet']} ft, "
            f"three-point {geometry['median_three_feet']} ft, "
            f"{geometry['inside_the_court']} of {geometry['located']} "
            'located shots inside the court. A three has to come from '
            'further out than a two and a shot has to land on a court; '
            "where it does not, the coordinate is not what this module "
            'thinks it is and nothing should be rated off it.',
            '',
        ]
    lines += ['| points | band | attempts | made share |',
              '| --- | --- | --- | --- |']
    for (points, band), attempts in model['attempts'].items():
        rate = model['rates'][(points, band)]
        note = ' (pooled)' if (points, band) in model['borrowed_bands'] else ''
        lines.append(f'| {points} | {band}{note} | {attempts} | '
                     f'{100 * rate:.1f}% |')
    lines.append('')
    scored = sum(row['points'] for row in measured['games'])
    worth = sum(row['expected_points'] for row in measured['games'])
    lines += [
        f'Over these games the sides scored {scored} points from shots and '
        f'those shots were worth {worth:.0f} at the measured rates, a '
        f'difference of {scored - worth:+.0f}. Fitted on the same shots it '
        'is reporting, so that difference is not a finding: it is what the '
        'pooled bands cost, since a band that borrowed a rate is not valued '
        'at its own. A held-out season is what tests the fit.',
        '',
    ]
    scores = measured['scores']
    if scores['sides_checked']:
        worst = scores['worst']
        lines += [
            ('**It agrees with the archive\'s own scores**: '
             if scores['holds'] else
             '**IT DISAGREES WITH THE ARCHIVE\'S OWN SCORES, so these '
             'numbers are not usable:** ')
            + f"{scores['sides_matching']} of {scores['sides_checked']} "
            'sides were attributed exactly the points the archive already '
            f"holds for them ({100 * scores['matching_share']:.1f}%). The "
            f"furthest out is {worst['side']} in {worst['game_key']}: "
            f"{worst['attributed']} attributed against {worst['archive']} "
            f"on record, {worst['difference']:+d}. Every point in basketball "
            'comes from a shot or a free throw, so this is the check that '
            'the shots were read right.',
            '',
        ]
        # A side attributed NOTHING is a side whose shots we do not hold --
        # coverage, not arithmetic -- and it dwarfs every real misread in
        # `worst`. Reported apart, with the furthest out of the sides we
        # actually stored shots for, which is the number that says whether a
        # shot was read right.
        missing = scores.get('sides_with_nothing_attributed') or 0
        if missing:
            read = scores.get('worst_read')
            lines += [
                f'Of the sides that disagree, **{missing} were attributed '
                'nothing at all**, which means this archive holds no shot '
                'for them rather than that their shots were read wrong -- '
                'a side whose plays named a team the archive does not carry '
                'keeps its ESPN id and a NULL team key by design. '
                + (f"The furthest out of the sides we DO hold shots for is "
                   f"{read['side']} in {read['game_key']}: "
                   f"{read['attributed']} attributed against "
                   f"{read['archive']} on record, {read['difference']:+d}."
                   if read else
                   'No side with any shots stored disagrees at all.'),
                '',
            ]
    else:
        lines += ['No side could be checked against the archive\'s own '
                  'scores, so nothing here is corroborated.', '']
    return '\n'.join(lines)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--season', type=int, action='append', default=None,
                        help='Measure only this season. Repeatable.')
    parser.add_argument('--db', default=None)
    parser.add_argument('--report', default=None,
                        help='Write the measurement as JSON here too.')
    args = parser.parse_args(argv)
    connection = connect(args.db)
    measured = summarize(connection, args.season)
    print(render(measured))
    if args.report:
        path = Path(args.report)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(
            {'seasons': measured['seasons'], 'shots': measured['shots'],
             'geometry': measured['geometry'],
             'scores': measured['scores'],
             'model': {'rates': {f'{points}|{band}': rate for (points, band),
                                 rate in measured['model']['rates'].items()},
                       'attempts': {f'{points}|{band}': attempts
                                    for (points, band), attempts
                                    in measured['model']['attempts'].items()},
                       'pooled': measured['model']['pooled'],
                       'shots_fitted': measured['model']['shots_fitted']},
             'games': measured['games']},
            indent=2, sort_keys=True))
    if measured['shots'] and not measured['geometry']['holds']:
        print('::error::the coordinate geometry check failed, so these '
              'rates are not usable')
        return 1
    if measured['shots'] and not measured['scores']['sides_checked']:
        print('::error::no side could be checked against the archive\'s own '
              'final scores, so nothing measured here is corroborated')
        return 1
    if measured['shots'] and not measured['scores']['holds']:
        print('::error::the points attributed to a side do not match the '
              "archive's own final scores, so these rates are not usable")
        return 1
    return 0


if __name__ == '__main__':
    sys.exit(main())
