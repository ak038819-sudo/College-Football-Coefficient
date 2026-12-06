"""Season-level impact grades for the seasons with no box score at all.

`src/nba/player_impact.py` estimates a grade for every APPEARANCE, from
the box-score line the archive carries for that game. It reaches 2001-02,
and it stops there because that is where our archive starts: there is no
per-player per-game row before it anywhere we can reach, and the Kaggle
historical set that carries team games back to 1946-47 has none at all.

Basketball Reference's Box Plus/Minus is a SEASON number, and it is
already the shape this rating wants -- points per 100 possessions above
league average, split into an offensive and a defensive half. It reaches
**1973-74**, which is as far back as it can: it needs turnovers and
minutes, and the league recorded neither before then. So this module
turns a season of it into one grade a side, rescaled onto ESPN's measured
scale by coefficients `src/nba/fit_bpm_impact.py` fits against the
seasons where both exist.

**A SEASON IS ONE STEP OF THE REPLAY, NOT 82.** `player_elo` walks graded
appearances in order and weighs each by the possessions behind it. A
season-level grade is one such step, with the season's possessions as its
exposure. That is a real coarsening and it is not hidden: the rating
moves once a season in these years, the `evidence` column says which
model produced it, and nothing here may be mistaken for the game-by-game
path. It is as fine as the evidence is, and no finer.

**BPM IS WIDER THAN THE SCALE IT IS MAPPED ONTO.** Measured over the
1,388 player-seasons where the two overlap, BPM predicts a season's own
measured grade at r = 0.909, and the fit is about 0.69 -- BPM's spread is
roughly 1.45 times ESPN's. So the mapping is fitted, never a copy, and a
straight copy would overstate every extreme in fifty years of history.

**DEFENCE IS THE WEAK HALF, AS IT IS EVERYWHERE IN THIS LAYER.** Offence
comes out near 0.90 and defence near 0.72, which is better than the
box-only estimate's 0.56 but well short of a measurement. The export
publishes the evidence per season and the page is required to say so.

**WHY NOT WIN SHARES, WHICH REACHES 1946-47.** Measured on the same
overlap: WS/48 predicts at 0.80 and PER at 0.79, against BPM's 0.91, and
Win Shares' defensive half at 0.61. More importantly Win Shares is a
cumulative volume measure, so a rate-per-100 rating cannot read it
without inventing the denominator. 1974 is the floor, and it is the
source's floor rather than ours.
"""

import csv
import json
from pathlib import Path

DEFAULT_ARCHIVE = Path('data/nba/impact/player_advanced.csv')
DEFAULT_CONFIG = Path('config/nba_bpm_impact.json')

# What `evidence` says about a grade this module produced. It is its own
# tier: `player_impact`'s two values both mean a box-score line was read,
# and no box-score line exists for these seasons.
ESTIMATED_FROM_BPM = 'estimated-season-bpm'

# The first season Basketball Reference computes BPM for, and the leagues
# whose rows belong to the NBA's own history. The BAA seasons carry no BPM
# and are kept only so that the archive reads the same here as it does in
# `src/nba/titles/season_totals.py`.
FIRST_SEASON = 1974
LEAGUES = ('NBA', 'BAA')
# The season our own per-game archive owns. A season at or above this is
# estimated from its box scores, or measured, and never from BPM.
OUR_FIRST_SEASON = 2002

# The least a season must carry before its grade is evidence. BPM over a
# handful of minutes is not a small number, it is a wild one: ungated,
# these 9,736 player-seasons run from -60.8 to +61.1, and every extreme
# of that comes from under 100 minutes. At this floor 7,274 remain, with
# a spread of 1.73 and a range of -6.0 to +8.5 -- beside ESPN's measured
# spread of 1.97 and maxima of 8 to 9.5, which is the scale the replay
# expects. It is the same 500 minutes `player_elo.ELIGIBLE_MINUTES` uses
# to decide whether a man may be ranked, kept here as its own constant so
# that this module does not import the replay it feeds.
ELIGIBLE_MINUTES = 500.0

SIDES = {'offense': 'obpm', 'defense': 'dbpm'}
TOTAL = 'bpm'
# A season total row is printed once per club and once combined.
COMBINED_TEAM = 'TOT'


class BpmImpactError(Exception):
    pass


def _number(value):
    if value in (None, '', 'NA'):
        return None
    return float(value)


def read_archive(path=None, *, first=FIRST_SEASON, through=OUR_FIRST_SEASON - 1):
    """One row per player-season, the combined row where a man was traded.

    A season outside [`first`, `through`] is not returned at all: the
    seasons our own archive owns are not this module's to grade, and a row
    with no BPM cannot be rescaled into one.
    """
    target = Path(path) if path is not None else DEFAULT_ARCHIVE
    if not target.exists():
        raise BpmImpactError(f'{target} does not exist')
    held = {}
    with target.open(newline='', encoding='utf-8') as file:
        for row in csv.DictReader(file):
            if row['lg'] not in LEAGUES:
                continue
            season = int(row['season'])
            if not first <= season <= through:
                continue
            if _number(row[TOTAL]) is None:
                continue
            key = season, row['player_id']
            if key in held and row['tm'] != COMBINED_TEAM:
                continue
            held[key] = row
    return [_entry(row) for _, row in sorted(held.items())]


def _entry(row):
    return {
        'season': int(row['season']),
        'player_id': row['player_id'],
        'player': row['player'],
        'team': row['tm'],
        'games': int(row['g']) if row['g'] not in ('', 'NA') else None,
        'minutes': _number(row['mp']),
        TOTAL: _number(row[TOTAL]),
        'obpm': _number(row['obpm']),
        'dbpm': _number(row['dbpm']),
    }


def load(path=None):
    """The committed coefficients, checked against the sides here.

    A fitted pair is meaningless without knowing which column it was
    fitted against, so the config carries the column name per side and
    this refuses a config naming a column this code does not read. The
    alternative is a model that still evaluates and is silently wrong.
    """
    target = Path(path) if path is not None else DEFAULT_CONFIG
    if not target.exists():
        raise BpmImpactError(
            f'{target} does not exist; run '
            'python -m src.nba.fit_bpm_impact to fit it')
    config = json.loads(target.read_text(encoding='utf-8'))
    model = config.get('model') or {}
    for side, column in SIDES.items():
        fitted = model.get(side) or {}
        if fitted.get('feature') != column:
            raise BpmImpactError(
                f'{target} fitted {side} on {fitted.get("feature")!r} and '
                f'this code reads {column!r}')
        for name in ('slope', 'intercept'):
            if not isinstance(fitted.get(name), (int, float)):
                raise BpmImpactError(f'{target} has no {side} {name}')
    return config


def grade(entry, config):
    """The two rescaled grades, or None where the season carries no split.

    Both halves are required. BPM's own total is not substituted for a
    missing half: the replay keeps the two sides on separate denominators
    and a rating built from one of them twice is not a rating.
    """
    model = config['model']
    values = {}
    for side, column in SIDES.items():
        measured = entry.get(column)
        if measured is None:
            return None
        fitted = model[side]
        values[side] = fitted['slope'] * measured + fitted['intercept']
    return values


def qualified(entries, *, minimum=ELIGIBLE_MINUTES):
    """The seasons whose grade is evidence rather than noise.

    A season with no minutes recorded at all is not admitted on the
    strength of the missing figure: the archive carries minutes for every
    season BPM exists in, so an absent one is a defect and not a zero.
    """
    return [entry for entry in entries
            if entry['minutes'] is not None and entry['minutes'] >= minimum]


def seasons(entries):
    return sorted({entry['season'] for entry in entries})
