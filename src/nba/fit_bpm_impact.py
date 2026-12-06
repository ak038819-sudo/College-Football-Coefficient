"""Fit Box Plus/Minus onto ESPN's measured grades, and say what it is worth.

The two sources overlap: ESPN's measured net points begin in 2018-19 and
Basketball Reference's BPM archive ends after 2021-22, so there are four
seasons where a player has both a BPM and a measured grade. This fits one
slope and one intercept a side on that overlap and writes them to
`config/nba_bpm_impact.json`, which `src/nba/bpm_impact.py` reads.

**THE TARGET IS THE SEASON'S OWN GRADE, NOT THE RATING IT ENDS ON.** A
season-end rating is a career quantity: it carries every earlier season
inside it, so fitting against it would be fitting partly against a
player's past. The target here is the possessions-weighted mean of the
season's own measured appearance grades, which is exactly the quantity
one season-level step of the replay has to stand in for.

**IT IS SCORED ON A SEASON IT DID NOT SEE.** Each overlapping season is
held out in turn, the model is fitted on the others, and the held-out
season's grades are predicted. A model scored on its own fitting data
says nothing, and four seasons is few enough that the temptation would
otherwise be real.

**WHY THIS CANNOT BE FITTED FROM THE REPOSITORY.** The per-season
measured grades live in the NBA archive, which is rebuilt from the
provider's feeds and is not committed. So this runs where the archive
does -- in the refresh workflow -- and prints the fit and its validation
for the coefficients to be committed from.
"""

import argparse
import json
import sqlite3
import statistics
import sys
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

from . import bpm_impact, net_points
from .awards import strict_name
from .store import connect

MEASURED = 'espn-net-points'
# The least a player-season must carry on each side before it is evidence.
# `net_points` uses the same floor for a graded season.
MINIMUM_POSSESSIONS = 500.0

SEASON_GRADES = """
SELECT n.season        AS season,
       n.person_key    AS person_key,
       p.full_name     AS full_name,
       SUM(n.offense_net_points)       AS offense_net_points,
       SUM(n.defense_net_points)       AS defense_net_points,
       SUM(n.offense_team_possessions) AS offense_team_possessions,
       SUM(n.defense_team_possessions) AS defense_team_possessions,
       COUNT(*)                        AS graded_games
  FROM player_net_points AS n
  JOIN person AS p ON p.person_key = n.person_key
 WHERE n.evidence = ?
   AND n.played = 1
   AND n.offense_net_points IS NOT NULL
   AND n.defense_net_points IS NOT NULL
   AND n.offense_team_possessions > 0
   AND n.defense_team_possessions > 0
 GROUP BY n.season, n.person_key, p.full_name
"""


def measured_seasons(connection, *, minimum=MINIMUM_POSSESSIONS):
    """One row a player-season: its own possessions-weighted grade a side."""
    rows = []
    for row in connection.execute(SEASON_GRADES, (MEASURED,)):
        offense = float(row['offense_team_possessions'])
        defense = float(row['defense_team_possessions'])
        if offense < minimum or defense < minimum:
            continue
        rows.append({
            'season': int(row['season']),
            'person_key': row['person_key'],
            'name': strict_name(row['full_name']),
            'offense': 100 * float(row['offense_net_points']) / offense,
            'defense': 100 * float(row['defense_net_points']) / defense,
            'offense_possessions': offense,
            'defense_possessions': defense,
            'graded_games': int(row['graded_games']),
        })
    return rows


def pair(measured, archive):
    """Join the two sources on season and normalised name.

    There is no shared identifier: the archive is Basketball Reference's
    and the grades are ESPN's. A name that resolves to two player-seasons
    in one season on either side is dropped rather than guessed, because a
    wrong join here moves a coefficient and never raises.

    **A SEASON THE ARCHIVE DOES NOT REACH IS NOT AN AMBIGUOUS NAME.** The
    archive ends after 2021-22 and the measured grades run to the current
    season, so most unjoined rows are simply outside its range. Counting
    those as ambiguous reported 2,082 dropped names against 1,615 joined
    and made a clean join look like a broken one.
    """
    covered = {row['season'] for row in archive}
    counts = defaultdict(int)
    for row in archive:
        counts['a', row['season'], strict_name(row['player'])] += 1
    for row in measured:
        counts['m', row['season'], row['name']] += 1
    by_name = {(row['season'], strict_name(row['player'])): row for row in archive}
    joined = []
    dropped = {'outside_archive_seasons': 0, 'ambiguous_name': 0, 'absent_from_archive': 0}
    for row in measured:
        key = row['season'], row['name']
        if key[0] not in covered:
            dropped['outside_archive_seasons'] += 1
            continue
        if counts['a', key[0], key[1]] > 1 or counts['m', key[0], key[1]] > 1:
            dropped['ambiguous_name'] += 1
            continue
        entry = by_name.get(key)
        if entry is None:
            dropped['absent_from_archive'] += 1
            continue
        joined.append(dict(row, bpm=entry[bpm_impact.TOTAL],
                           obpm=entry['obpm'], dbpm=entry['dbpm']))
    return joined, dropped


def line(rows, target, feature):
    """One slope and one intercept, by least squares, without numpy."""
    xs = [row[feature] for row in rows]
    ys = [row[target] for row in rows]
    if len(xs) < 2:
        raise ValueError(f'{len(xs)} rows cannot fit a line')
    mean_x, mean_y = statistics.fmean(xs), statistics.fmean(ys)
    covariance = sum((x - mean_x) * (y - mean_y) for x, y in zip(xs, ys))
    variance = sum((x - mean_x) ** 2 for x in xs)
    if variance == 0:
        raise ValueError(f'{feature} does not vary')
    slope = covariance / variance
    return slope, mean_y - slope * mean_x


def score(rows, target, feature, slope, intercept):
    predicted = [slope * row[feature] + intercept for row in rows]
    actual = [row[target] for row in rows]
    errors = [abs(a - p) for a, p in zip(actual, predicted)]
    return {
        'rows': len(rows),
        'correlation': statistics.correlation(actual, predicted)
        if len(rows) > 1 and len(set(predicted)) > 1 else None,
        'median_absolute_error': statistics.median(errors),
        'rmse': (sum((a - p) ** 2 for a, p in zip(actual, predicted)) / len(rows)) ** 0.5,
        'target_spread': statistics.stdev(actual) if len(rows) > 1 else None,
    }


def validate(rows, target, feature):
    """Hold out each season in turn and score the season it did not see."""
    report = []
    for season in sorted({row['season'] for row in rows}):
        held = [row for row in rows if row['season'] == season]
        rest = [row for row in rows if row['season'] != season]
        if len(rest) < 2 or not held:
            continue
        slope, intercept = line(rest, target, feature)
        report.append(dict(season=season, slope=slope, intercept=intercept,
                           **score(held, target, feature, slope, intercept)))
    return report


def fit(measured, archive):
    rows, dropped = pair(measured, archive)
    if not rows:
        raise ValueError('The two sources have no season and name in common')
    model, validation = {}, {}
    for side, column in bpm_impact.SIDES.items():
        usable = [row for row in rows if row[column] is not None]
        slope, intercept = line(usable, side, column)
        model[side] = {'feature': column, 'slope': slope, 'intercept': intercept,
                       'player_seasons': len(usable)}
        validation[side] = validate(usable, side, column)
    overlap = sorted({row['season'] for row in rows})
    return {
        'source': 'basketball-reference-box-plus-minus',
        'target': 'espn-analytics-net-points-season-grade',
        'evidence': bpm_impact.ESTIMATED_FROM_BPM,
        'first_season': bpm_impact.FIRST_SEASON,
        'through_season': bpm_impact.OUR_FIRST_SEASON - 1,
        'first_measured_season': net_points.FIRST_SEASON,
        'overlap_seasons': overlap,
        'overlap_player_seasons': len(rows),
        'unjoined_measured_seasons': dropped,
        'minimum_possessions_a_side': MINIMUM_POSSESSIONS,
        'fitted_at': datetime.now(timezone.utc).isoformat(),
        'model': model,
        'validation': validation,
    }


def summarise(config):
    dropped = config['unjoined_measured_seasons']
    lines = [f'BPM fitted on {config["overlap_player_seasons"]} player-seasons '
             f'over {len(config["overlap_seasons"])} overlapping seasons; '
             f'measured rows not joined: '
             + ', '.join(f'{count} {reason.replace("_", " ")}'
                         for reason, count in sorted(dropped.items()))]
    for side in sorted(config['model']):
        model = config['model'][side]
        lines.append(f'  {side:8s} = {model["slope"]:+.4f} * {model["feature"]}'
                     f' {model["intercept"]:+.4f}')
        for row in config['validation'][side]:
            correlation = 'n/a' if row['correlation'] is None else f'{row["correlation"]:+.3f}'
            lines.append(f'    held out {row["season"]}: r={correlation} '
                         f'median |err|={row["median_absolute_error"]:.2f} '
                         f'rmse={row["rmse"]:.2f} on {row["rows"]} player-seasons')
    return '\n'.join(lines)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--db', type=Path, default=None,
                        help='The NBA archive the measured grades come from')
    parser.add_argument('--archive', type=Path, default=None,
                        help='The committed advanced-statistics archive')
    parser.add_argument('--out', type=Path, default=bpm_impact.DEFAULT_CONFIG)
    parser.add_argument('--dry-run', action='store_true',
                        help='Print the fit and write nothing')
    args = parser.parse_args(argv)
    with connect(args.db) as connection:
        connection.row_factory = sqlite3.Row
        measured = measured_seasons(connection)
    if not measured:
        print('The archive carries no measured season grades; nothing to fit '
              'against.', file=sys.stderr)
        return 1
    archive = bpm_impact.read_archive(args.archive, first=bpm_impact.FIRST_SEASON,
                                      through=max(row['season'] for row in measured))
    config = fit(measured, archive)
    print(summarise(config))
    # The whole config, so that a dry run's coefficients are committed by
    # copying them rather than by retyping them, which is how a digit goes
    # missing.
    print('--- config/nba_bpm_impact.json ---')
    print(json.dumps(config, indent=2, sort_keys=True))
    print('--- end ---')
    if not args.dry_run:
        args.out.write_text(json.dumps(config, indent=2, sort_keys=True) + '\n',
                            encoding='utf-8')
        print(f'wrote {args.out}')
    return 0


if __name__ == '__main__':
    sys.exit(main())
