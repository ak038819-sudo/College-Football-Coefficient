"""Estimated per-game grades, for the seasons ESPN publishes none for.

`src/nba/net_points.py` imports ESPN's measured net points, which begin in
2018-19 and cannot go further back: the archive publishes no earlier season
([[nba-player-impact-how-far-back]]). This module fills 2001-02 to 2017-18
by ESTIMATING the same two grades from the one thing the archive does carry
for every season -- the box-score line -- using coefficients fitted against
ESPN's own grades by `src/nba/fit_player_impact.py`.

**AN ESTIMATE IS STORED AS AN ESTIMATE.** Every row this writes carries an
`evidence` value saying which model produced it, the export publishes that
value for each season, and the page says so beside the number. The one thing
this layer must never do is let an estimate pass for a measurement.

WHY NOT REBUILD THE LINEUPS INSTEAD. Measured 2026-12-02 over 40-game
samples: the ESPN play-by-play's substitution record is only complete from
2017-18. In 2016-17 a median of ELEVEN players a game end up adrift of the
box score, the worst by a median of 21 minutes, and not one of 40 games came
within 10; in 2018-19 the median is zero. So a stint rebuild reaches exactly
one season further back than the measured grades already do, which is why
the reach comes from a box-score model and not from lineups.

**WHAT IT IS WORTH, measured by holding out one season at a time**, fitting
on the other eight, estimating that season's grades game by game, replaying
them, and comparing the rating each man ends the season on with the rating
ESPN's own grades give him:

| features | seasons it serves | rating r, median (range) | error, median (range) |
| --- | --- | --- | --- |
| box line and plus/minus | 2008-09 to 2017-18 | 0.90 (0.75 - 0.95) | 1.88 (1.48 - 3.21) |
| box line alone | 2001-02 to 2007-08 | 0.82 (0.70 - 0.91) | 2.57 (1.93 - 3.55) |

Nine held-out seasons each, 484 to 604 men a season, the error in impact
points. An impact point is 25 Elo on the displayed scale, so the better
model typically lands within about 47 Elo of the measured rating and the
plainer one within about 64. The MEDIANS are what the page quotes: its own
best season is not a number it can stand behind. **OFFENCE IS NEARLY SOLVED AND DEFENCE IS NOT**: at season level the box
line predicts the offensive half at r = 0.95 and the defensive half at 0.56,
which plus/minus lifts to 0.83. Plus/minus exists in this feed from 2008-09,
so the defensive half of 2001-08 is the weakest number here and the page is
required to say so.

CLUB STRENGTH WAS TRIED AND DROPPED. Adding each side's pre-game club rating
and the home flag moved the held-out rating correlation by 0.001-0.009 --
nothing -- so the model does not read them and this module does not join
them.

**POSSESSIONS ARE ESTIMATED, AND ONLY THE DECAY USES THEM.** A grade is a
rate per 100 possessions, and the model predicts the rate directly, so the
possession count never enters the number itself: it is the EXPOSURE the
replay's half-life weighs a game by. Minutes played over 48, times the
team's box-score possessions, reproduces ESPN's own on-floor count at
r = 0.992 over 60,000 appearances, 4% high (bias +1.86 of 47.4). A 4% error
in a decay weight is immaterial; a 4% error in a rate would not be, which is
why the rate is never divided by this.
"""

import argparse
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

from .store import connect, record_snapshot

# The box-score columns a line is read from, in the order the coefficients
# are written. **THE ORDER IS PART OF THE CONFIG**: a fitted vector read
# against a different order is silently a different model, which is why
# `load` checks the names the config was fitted with rather than trusting
# this tuple to have stayed still.
BOX_COLUMNS = (
    'points', 'rebounds', 'offensive_rebounds', 'defensive_rebounds',
    'assists', 'steals', 'blocks', 'turnovers', 'fouls',
    'field_goals_made', 'field_goals_attempted', 'threes_made',
    'threes_attempted', 'free_throws_made', 'free_throws_attempted',
)
# Everything a feature vector holds, after the per-36 box rates above.
EXTRA_FEATURES = ('minutes', 'started')
PLUS_MINUS_FEATURE = 'plus_minus_per_36'

# What `evidence` says about a stored grade.
MEASURED = 'espn-net-points'
ESTIMATED_WITH_PLUS_MINUS = 'estimated-box-and-plus-minus'
ESTIMATED_FROM_BOX = 'estimated-box'

# `person_game.season_type`. The published layer estimates the regular
# season only; the measurement script reads the postseason to say what
# estimating it would do.
REGULAR = 'regular'
POSTSEASON = 'postseason'

# The first season of the archive. Before 2001-02 there is no box-score
# line here to read, so there is nothing to estimate from.
FIRST_SEASON = 2002

# Per-36 is the rate the model was fitted on, and 48 minutes is the game a
# player's share of his team's possessions is taken from. Overtime stretches
# both sides equally, so the share is unaffected.
MINUTES_PER_GAME = 48.0
RATE_MINUTES = 36.0
# The free-throw weight in the box-score possession estimate, which is the
# same 0.44 `src/nba/export.py` uses. One convention, stated once.
FREE_THROW_WEIGHT = 0.44

DEFAULT_CONFIG = Path('config/nba_player_impact.json')

MODEL_NAME = 'player-impact-estimate'


class PlayerImpactError(RuntimeError):
    """The fitted model is missing, or is not the one this code evaluates."""


def feature_names(with_plus_minus):
    """The feature order a coefficient vector is written against."""
    names = tuple(f'{column}_per_36' for column in BOX_COLUMNS)
    names += EXTRA_FEATURES
    if with_plus_minus:
        names += (PLUS_MINUS_FEATURE,)
    return names


def features(row, with_plus_minus):
    """One appearance as the numbers the model reads.

    A line with no minutes has no rates at all -- every one of them divides
    by the minutes -- so the caller must not offer one. `estimate_season`
    is what keeps that promise.
    """
    minutes = float(row['minutes'])
    if minutes <= 0:
        raise PlayerImpactError('an appearance with no minutes has no rates')
    values = [RATE_MINUTES * float(row[column] or 0.0) / minutes
              for column in BOX_COLUMNS]
    values.append(minutes)
    values.append(1.0 if row['started'] else 0.0)
    if with_plus_minus:
        values.append(RATE_MINUTES * float(row['plus_minus'] or 0.0) / minutes)
    return values


def predict(coefficients, intercept, values):
    """The model's answer for one feature vector."""
    if len(coefficients) != len(values):
        raise PlayerImpactError(
            'the fitted model takes %d features and was given %d'
            % (len(coefficients), len(values)))
    return intercept + sum(one * other
                           for one, other in zip(coefficients, values))


def box_possessions(row, side):
    """A team's possessions in a game, from its own box score.

    The standard estimate: shots that were not rebounded by the shooting
    team, plus turnovers, plus a free-throw trip's share.

    **THE TURNOVER COUNT IS `possession_turnovers`, NOT `total_turnovers`.**
    The archive derives that column per season precisely because the feed's
    meaning moves: 2001-02 to 2011-12 set `team_turnovers` to a COPY of
    `turnovers`, so their `total_turnovers` counts the team's turnovers
    TWICE -- a measured 28.9 a game against a true 14.5 -- and 2017-18
    carries no total at all. Reading the raw total would have inflated
    every possession count of 2002-2012 by about 15%, which is exactly the
    span this module exists to estimate. The derived column is taken, and
    the raw ones are only a fallback for a row built before it existed.
    """
    prefix = 'own' if side == 'own' else 'foe'
    attempts = float(row[f'{prefix}_field_goals_attempted'] or 0.0)
    rebounds = float(row[f'{prefix}_offensive_rebounds'] or 0.0)
    turnovers = row.get(f'{prefix}_possession_turnovers')
    if turnovers is None:
        turnovers = row.get(f'{prefix}_total_turnovers')
    if turnovers is None:
        turnovers = row.get(f'{prefix}_turnovers')
    throws = float(row[f'{prefix}_free_throws_attempted'] or 0.0)
    return (attempts - rebounds + float(turnovers or 0.0)
            + FREE_THROW_WEIGHT * throws)


def exposure(row, side):
    """A player's share of one side's possessions, from his minutes."""
    share = float(row['minutes']) / MINUTES_PER_GAME
    return share * box_possessions(row, side)


def load(path=None):
    """The committed coefficients, checked against the features here.

    A fitted vector is meaningless without the feature ORDER it was fitted
    against, so the config carries the names and this refuses a config
    whose names are not the ones `features` now produces. The alternative
    is a model that still evaluates, still looks sane, and is wrong.
    """
    target = Path(path) if path is not None else DEFAULT_CONFIG
    if not target.exists():
        raise PlayerImpactError(
            f'{target} does not exist; run '
            'python -m src.nba.fit_player_impact to fit it')
    config = json.loads(target.read_text(encoding='utf-8'))
    for name, with_plus_minus in (('with_plus_minus', True),
                                  ('box_only', False)):
        model = config.get('models', {}).get(name)
        if not model:
            raise PlayerImpactError(f'{target} has no {name} model')
        expected = list(feature_names(with_plus_minus))
        if list(model.get('features') or ()) != expected:
            raise PlayerImpactError(
                f'{target}\'s {name} model was fitted on '
                f'{model.get("features")}, and this code produces {expected}')
        for half in ('offense', 'defense'):
            side = model.get(half) or {}
            if len(side.get('coefficients') or ()) != len(expected):
                raise PlayerImpactError(
                    f'{target}\'s {name} {half} model has '
                    f'{len(side.get("coefficients") or ())} coefficients for '
                    f'{len(expected)} features')
    return config


def appearances(connection, season, *, season_type=REGULAR):
    """Every appearance of a season, with the box scores it is rated from.

    One row holds the player's own line and both teams' box scores, which
    is everything the estimate needs. A game with no team box score on
    either side is left out rather than estimated from a possession count
    nobody has.

    `season_type` defaults to the regular season, which is the only stage
    the published layer estimates. `scripts/measure_nba_postseason_impact`
    asks for `'postseason'` to measure what estimating it would do; see
    `docs/nba-postseason-impact-measurement.md`.
    """
    rows = connection.execute(
        'SELECT pg.person_key, pg.game_key, pg.season, pg.team_key, '
        '       pg.home_away, pg.started, pg.minutes, pg.plus_minus, '
        + ', '.join(f'pg.{column}' for column in BOX_COLUMNS) + ', '
        '       own.field_goals_attempted AS own_field_goals_attempted, '
        '       own.offensive_rebounds   AS own_offensive_rebounds, '
        '       own.possession_turnovers AS own_possession_turnovers, '
        '       own.total_turnovers      AS own_total_turnovers, '
        '       own.turnovers            AS own_turnovers, '
        '       own.free_throws_attempted AS own_free_throws_attempted, '
        '       foe.field_goals_attempted AS foe_field_goals_attempted, '
        '       foe.offensive_rebounds   AS foe_offensive_rebounds, '
        '       foe.possession_turnovers AS foe_possession_turnovers, '
        '       foe.total_turnovers      AS foe_total_turnovers, '
        '       foe.turnovers            AS foe_turnovers, '
        '       foe.free_throws_attempted AS foe_free_throws_attempted '
        'FROM person_game pg '
        'JOIN game g ON g.game_key = pg.game_key '
        'JOIN team_game_box own ON own.game_key = pg.game_key '
        '                      AND own.team_key = pg.team_key '
        'JOIN team_game_box foe ON foe.game_key = pg.game_key '
        '                      AND foe.team_key = pg.opponent_key '
        'WHERE pg.season = ? AND pg.played = 1 AND pg.minutes > 0 '
        '  AND pg.season_type = ? AND g.completed = 1 '
        'ORDER BY pg.game_date, pg.game_key, pg.person_key',
        (int(season), str(season_type)))
    return [dict(row) for row in rows]


def evidence_for(season, config):
    """Which model a season is estimated with, or None to leave it alone.

    The split is the feed's, not a preference: `person_game.plus_minus` is
    populated for every appearance from 2008-09 and for NOT ONE before it.
    """
    first_plus_minus = int(config.get('first_plus_minus_season', 2009))
    if int(season) >= int(config.get('first_measured_season', 2019)):
        return None
    if int(season) >= first_plus_minus:
        return ESTIMATED_WITH_PLUS_MINUS
    return ESTIMATED_FROM_BOX


def estimate_season(connection, season, config, *, season_type=REGULAR,
                    evidence=None):
    """One season's estimated grades, in the shape the grades table takes.

    `season_type` is the published regular season unless a measurement
    asks otherwise. Nothing stores a stage other than the default: see
    `replace_season`, which is the only writer.

    `evidence` names a model instead of letting the season choose one.
    That is how a measured season can be estimated at all --
    `evidence_for` returns None there, because the published layer must
    never estimate over a measurement -- and it is the only way to check
    an estimate against the grades it is trying to reproduce.
    """
    evidence = evidence if evidence is not None else evidence_for(season,
                                                                  config)
    if evidence is None:
        return [], evidence
    with_plus_minus = evidence == ESTIMATED_WITH_PLUS_MINUS
    model = config['models']['with_plus_minus' if with_plus_minus
                             else 'box_only']
    offense, defense = model['offense'], model['defense']
    rows = []
    for row in appearances(connection, season, season_type=season_type):
        values = features(row, with_plus_minus)
        made = exposure(row, 'own')
        allowed = exposure(row, 'foe')
        if made <= 0 or allowed <= 0:
            # No possessions on a side is no grade on that side, exactly as
            # it is for a measured row: the rate would divide by zero.
            continue
        offense_rate = predict(offense['coefficients'],
                               offense['intercept'], values)
        defense_rate = predict(defense['coefficients'],
                               defense['intercept'], values)
        rows.append({
            'person_key': row['person_key'],
            'game_key': row['game_key'],
            'season': int(season),
            'team_key': row['team_key'],
            # The archive's own ids. An estimate comes from no source row,
            # so these name where it DID come from rather than inventing an
            # NBA id that would read as a crosswalk nobody can audit.
            'source_player_id': 'estimated',
            'source_game_id': 'estimated',
            'source_team_id': 'estimated',
            'home': 1 if row['home_away'] == 'home' else 0,
            'started': 1 if row['started'] else 0,
            'played': 1,
            'seconds_played': int(round(float(row['minutes']) * 60.0)),
            # Back to net points from the rate, because that is what the
            # table holds and what the replay divides again.
            'offense_net_points': offense_rate * made / 100.0,
            'defense_net_points': defense_rate * allowed / 100.0,
            'offense_team_possessions': made,
            'defense_team_possessions': allowed,
            'resolved_by': 'the box score',
            'evidence': evidence,
        })
    return rows, evidence


def replace_season(connection, season, rows, *, snapshot_id=None):
    """Store one season's estimates, replacing whatever was there.

    Only ever the estimated rows: a measured season is not touched here,
    and `evidence` in the DELETE is what guarantees it. A refresh that
    estimated over a measurement would be the one mistake this layer
    cannot be allowed to make.
    """
    season = int(season)
    connection.execute(
        'DELETE FROM player_net_points WHERE season = ? AND evidence != ?',
        (season, MEASURED))
    columns = ('person_key', 'game_key', 'season', 'team_key',
               'source_player_id', 'source_game_id', 'source_team_id',
               'home', 'started', 'played', 'seconds_played',
               'offense_net_points', 'defense_net_points',
               'offense_team_possessions', 'defense_team_possessions',
               'resolved_by', 'evidence')
    if rows:
        names = ', '.join(columns + ('snapshot_id',))
        marks = ', '.join('?' * (len(columns) + 1))
        connection.executemany(
            f'INSERT INTO player_net_points ({names}) VALUES ({marks})',
            [tuple(row[column] for column in columns) + (snapshot_id,)
             for row in rows])
    connection.commit()
    return dict(stored=len(rows),
                people=len({row['person_key'] for row in rows}),
                games=len({row['game_key'] for row in rows}))


def seasons_to_estimate(connection, config):
    """Every season of the schedule an estimate is wanted for."""
    first = int(config.get('first_measured_season', 2019))
    rows = connection.execute(
        'SELECT DISTINCT season FROM person_game WHERE season >= ? '
        'AND season < ? ORDER BY season', (FIRST_SEASON, first))
    return [int(one[0]) for one in rows]


def build(connection, *, seasons=None, config=None, now=None):
    """Estimate every season named, oldest first."""
    settings = config if config is not None else load()
    stamp = (now or datetime.now(timezone.utc)).isoformat()
    walk = (seasons if seasons is not None
            else seasons_to_estimate(connection, settings))
    snapshot_id = record_snapshot(
        connection, 'player_impact', stamp,
        source='person_game and team_game_box',
        source_revision=settings.get('fitted_on', ''),
        notes=json.dumps({'validation': settings.get('validation', {})},
                         sort_keys=True))
    reports = []
    for season in walk:
        rows, evidence = estimate_season(connection, season, settings)
        stored = replace_season(connection, season, rows,
                                snapshot_id=snapshot_id)
        reports.append(dict(season=int(season), evidence=evidence, **stored))
    return reports


def summarise(reports):
    lines = []
    for report in reports:
        lines.append('    %d  %-28s grades %6d  people %4d  games %5d'
                     % (report['season'], report['evidence'] or 'measured',
                        report['stored'], report['people'], report['games']))
    return '\n'.join(lines)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--db', default=None)
    parser.add_argument('--config', default=None)
    parser.add_argument('--seasons', default='',
                        help='comma-separated, e.g. 2002,2003; every season '
                             'before the measured ones by default')
    args = parser.parse_args(argv)
    named = [int(one) for one in args.seasons.replace(' ', '').split(',')
             if one]
    config = load(args.config)
    connection = connect(args.db)
    try:
        seasons = named or seasons_to_estimate(connection, config)
        if not seasons:
            print('No season needs an estimate.')
            return 1
        reports = build(connection, seasons=seasons, config=config)
    finally:
        connection.close()
    print('%d seasons, %d grades estimated'
          % (len(reports), sum(one['stored'] for one in reports)))
    print(summarise(reports))
    return 0


if __name__ == '__main__':
    sys.exit(main())
