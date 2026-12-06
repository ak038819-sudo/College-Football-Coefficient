"""Player Elo: replaying ESPN's net points into one rating a player.

`src/nba/net_points.py` stores a grade for every appearance -- how many
points above average a player's team scored, and allowed, per 100
possessions he was on the floor for. This module turns a career of those
into one number, by walking them in order and keeping a weighted average
that forgets at a fixed rate.

**THE RATING IS A WEIGHTED AVERAGE, NOT AN ELO UPDATE**, whatever it is
called on the page. There is no expectation and no error term: a grade is
already a measurement against the league, so the replay has nothing to
predict. What it does have is an exposure problem -- a 12-possession
appearance and a 95-possession one are not equal evidence -- and that is
what `exposure` weights and what the half-life is measured in.

    offence  = 100 * offensive net points / offensive team possessions
    defence  = 100 * defensive net points / defensive team possessions
    exposure = (offensive + defensive team possessions) / 2
    decay    = 2 ** (-exposure / HALF_LIFE_POSSESSIONS)

    weight  <- decay * weight  + (1 - decay)
    offence <- decay * offence + (1 - decay) * this game's offence
    defence <- decay * defence + (1 - decay) * this game's defence

    impact = offence / weight + defence / weight
    rating = 1500 + DISPLAY_SCALE * impact

**THE TWO SIDES HAVE DIFFERENT DENOMINATORS** and neither may stand in for
the other. A player's team has the ball for one count of possessions while
he is on the floor and the opponent for another; the archive carries both,
and `t_team_poss` is their sum, which is why the sum is not used here.

**ALL THREE ACCUMULATORS START AT ZERO, so the first grade IS the rating**:
`weight` is 1 - decay and the totals are (1 - decay) times the grade, so
the division returns the grade itself. That is deliberate -- a new player
is not asserted to be average -- and it is why the rating is provisional
until there are enough minutes behind it, rather than being pulled towards
1500 by a prior nobody measured.

**MINUTES DECIDE ELIGIBILITY, AND THEY COME FROM OUR OWN ARCHIVE.** A
player is shown once he has 500 minutes in the season being displayed,
counted from `person_game`, not from the grades. A game the grades missed
is a gap in the evidence, and it must not make a player who played look
like one who did not.

**NOTHING IS CARRIED FORWARD EXCEPT BY POSSESSIONS.** An offseason, an
injury, a trade: none of them touch the three accumulators, because only
new possessions move them. So a rating is continuous through a trade and
unchanged by a year out, and the replay is deterministic from its fixed
start season -- which lives in the model config, because changing it
changes every opening rating.
"""

import argparse
import json
import sys
from collections import defaultdict
from datetime import datetime, timezone

from . import bpm_impact, net_points, player_impact, season_impact
from .store import connect, record_snapshot

# The exposure, in possessions, at which a grade's weight has halved. 2,000
# is about eleven games of a starter's floor time: a 70-possession game
# then carries about 2.4% of a long history, which is the responsiveness
# the pilot settled on.
HALF_LIFE_POSSESSIONS = 2000.0
# Display only. 1500 is zero net impact and 25 points is +1 per 100.
DISPLAY_SCALE = 25.0
BASE_ELO = 1500.0
# Minutes in the displayed season before a rating is ranked or shown as
# settled.
ELIGIBLE_MINUTES = 500.0
# The replay's fixed start, which is where the EVIDENCE starts. ESPN's
# measured grades begin in 2018-19; `src/nba/player_impact.py` estimates the
# seasons back to 2001-02 from the box score, and
# `src/nba/season_impact.py` grades 1973-74 to 2000-01 from Box
# Plus/Minus, a season at a time, because no box-score line exists for
# those years at all. All three are walked by the one replay, oldest first,
# so a career that began in 1973-74 is one curve. Every row says which kind
# of evidence it is and the page says so too. Moving this changes every
# opening rating, so it is config, not an argument's default.
FIRST_SEASON = 1974
# Where the per-appearance archive begins. A season below this moves once,
# not 82 times, and that is the whole difference between the two paths.
APPEARANCE_FIRST_SEASON = 2002
RATE_BASE = 100.0

MODEL_NAME = 'player-net-points'

RATED = 'rated'
PROVISIONAL = 'provisional'
UNAVAILABLE = 'unavailable'


def rate(net, possessions):
    """A per-100 rate, or None where there is nothing to divide by."""
    if net is None or possessions is None or possessions <= 0:
        return None
    return RATE_BASE * net / possessions


def graded(row):
    """(offence, defence, exposure) for one appearance, or None.

    None is not a zero. A missing grade gives no update at all, which is
    what keeps a feed outage from reading as a run of average games.
    """
    offense = rate(row.get('offense_net_points'),
                   row.get('offense_team_possessions'))
    defense = rate(row.get('defense_net_points'),
                   row.get('defense_team_possessions'))
    if offense is None or defense is None:
        return None
    exposure = ((row.get('offense_team_possessions') or 0.0)
                + (row.get('defense_team_possessions') or 0.0)) / 2.0
    if exposure <= 0:
        return None
    return offense, defense, exposure


def decay(exposure, half_life=HALF_LIFE_POSSESSIONS):
    """How much of the history survives an appearance of this exposure."""
    if half_life <= 0:
        return 0.0
    return 2.0 ** (-float(exposure) / float(half_life))


class Impact:
    """One player's running offence, defence and weight.

    Nothing here is a rating until `weight` is above zero; before that the
    player has no evidence and `impact` is None rather than 1500.
    """

    __slots__ = ('weight', 'offense_total', 'defense_total', 'games',
                 'possessions')

    def __init__(self):
        self.weight = 0.0
        self.offense_total = 0.0
        self.defense_total = 0.0
        self.games = 0
        self.possessions = 0.0

    @property
    def measured(self):
        return self.weight > 0

    @property
    def offense(self):
        return self.offense_total / self.weight if self.measured else None

    @property
    def defense(self):
        return self.defense_total / self.weight if self.measured else None

    @property
    def impact(self):
        if not self.measured:
            return None
        return self.offense + self.defense

    def update(self, offense, defense, exposure,
               half_life=HALF_LIFE_POSSESSIONS):
        """Fold one appearance in, and return the impact after it."""
        kept = decay(exposure, half_life)
        fresh = 1.0 - kept
        self.weight = kept * self.weight + fresh
        self.offense_total = kept * self.offense_total + fresh * offense
        self.defense_total = kept * self.defense_total + fresh * defense
        self.games += 1
        self.possessions += exposure
        return self.impact


def elo(impact, scale=DISPLAY_SCALE):
    """The displayed rating for an impact, or None for no evidence."""
    if impact is None:
        return None
    return BASE_ELO + float(scale) * impact


def status(minutes, games, *, threshold=ELIGIBLE_MINUTES):
    """What a page may say about a rating.

    A player with no graded game at all is `unavailable`, not a 1500.
    """
    if not games:
        return UNAVAILABLE
    if (minutes or 0.0) >= threshold:
        return RATED
    return PROVISIONAL


def replay(rows, *, half_life=HALF_LIFE_POSSESSIONS, impacts=None):
    """Walk graded appearances in order and return one record each.

    `rows` must already be in the replay's order -- date, tip-off, game,
    person -- which `net_points.season_rows` returns them in. `impacts`
    carries state in from earlier seasons, so a multi-season replay is the
    same walk run on more rows.
    """
    carried = impacts if impacts is not None else defaultdict(Impact)
    records = []
    for row in rows:
        measured = graded(row)
        if measured is None:
            continue
        offense, defense, exposure = measured
        state = carried[row['person_key']]
        before = state.impact
        after = state.update(offense, defense, exposure, half_life)
        records.append({
            'person_key': row['person_key'],
            'game_key': row['game_key'],
            'season': row['season'],
            'game_date': row.get('game_date'),
            'offense_grade': offense,
            'defense_grade': defense,
            'game_grade': offense + defense,
            'exposure': exposure,
            'pregame_impact': before,
            'postgame_impact': after,
            # THE RUNNING HALVES, not this game's. `offense_grade` above is
            # what he was worth in this game alone; these two are what the
            # rating is made of, and they add to `postgame_impact`. A
            # snapshot that reported the game's halves beside the career
            # impact showed a man with an impact of +6.9 and an offence of
            # -8.1, which was his last night and not his season.
            'offense_impact': state.offense,
            'defense_impact': state.defense,
            'change': None if before is None else after - before,
        })
    return records, carried


def replay_seasons(rows, *, half_life=HALF_LIFE_POSSESSIONS, impacts=None):
    """Walk SEASON-level grades, one step a player, and return a record each.

    The same accumulators and the same decay as `replay`, because it is
    the same rating: what differs is that a step is a season rather than a
    night, and `game_key` is None because there is no game. A record with
    no game is kept out of `player_rating_game`, which is a log of
    appearances and would otherwise carry a fixture nobody played.
    """
    carried = impacts if impacts is not None else defaultdict(Impact)
    records = []
    for row in rows:
        exposure = row.get('exposure')
        offense, defense = row.get('offense_grade'), row.get('defense_grade')
        if offense is None or defense is None or not exposure \
                or exposure <= 0:
            continue
        state = carried[row['person_key']]
        before = state.impact
        after = state.update(offense, defense, exposure, half_life)
        records.append({
            'person_key': row['person_key'],
            'game_key': None,
            'season': row['season'],
            'game_date': None,
            'offense_grade': offense,
            'defense_grade': defense,
            'game_grade': offense + defense,
            'exposure': exposure,
            'pregame_impact': before,
            'postgame_impact': after,
            'offense_impact': state.offense,
            'defense_impact': state.defense,
            'change': None if before is None else after - before,
        })
    return records, carried


def season_minutes(connection, season):
    """Minutes each person played in a season, from our own archive."""
    rows = connection.execute(
        'SELECT person_key, COALESCE(SUM(minutes), 0) FROM person_game '
        "WHERE season = ? AND season_type = 'regular' AND played = 1 "
        'GROUP BY person_key', (int(season),))
    played = {person: float(minutes) for person, minutes in rows}
    if played:
        return played
    # NO `person_game` BEFORE 2001-02, so eligibility there comes from the
    # season-level layer's own minutes, which is the same archive the grade
    # came from. Only where our own archive has nothing for the season: a
    # season we hold box scores for is never measured from somewhere else.
    rows = connection.execute(
        'SELECT person_key, COALESCE(minutes, 0) FROM player_season_impact '
        'WHERE season = ?', (int(season),))
    return {person: float(minutes) for person, minutes in rows}


def snapshots(records, minutes, *, as_of, threshold=ELIGIBLE_MINUTES,
              scale=DISPLAY_SCALE):
    """One row a player: the rating after his last graded game of a season.

    The rating itself is a career quantity; the exposure and eligibility
    beside it are the season's, which is what the leaderboard ranks on.
    """
    latest, counted = {}, defaultdict(
        lambda: {'games': 0, 'possessions': 0.0})
    for record in records:
        latest[record['person_key']] = record
        tally = counted[record['person_key']]
        tally['games'] += 1
        tally['possessions'] += record['exposure']
    rows = []
    for person, record in latest.items():
        impact = record['postgame_impact']
        played = minutes.get(person, 0.0)
        tally = counted[person]
        rows.append({
            'person_key': person,
            'season': record['season'],
            'as_of': as_of,
            'elo': elo(impact, scale),
            'impact_per_100': impact,
            'offense_per_100': record['offense_impact'],
            'defense_per_100': record['defense_impact'],
            'season_minutes': played,
            'graded_games': tally['games'],
            'graded_possessions': tally['possessions'],
            'last_graded_game': record['game_key'],
            'status': status(played, tally['games'], threshold=threshold),
        })
    return rows


def next_window_error(rows, records, *, after=5, window=500.0,
                     eligible=None):
    """How wrong the rating is about a player's next `window` possessions.

    The diagnostic the pilot was validated on, and the reason the rating
    carries across seasons rather than resetting. For every player with
    enough of a previous season behind him, take the rating after his
    `after`th graded game and compare it with what he actually did over his
    next `window` possessions of exposure. Returned as a
    ROOT-MEAN-SQUARE error, in net points per 100.

    Measured on this archive, replaying from 2018-19 -- which is the
    reason the start season was moved back there:

    | season | from 2018-19 | from 2023-24 | reset each season |
    | --- | --- | --- | --- |
    | 2023-24 | 3.02 | 4.92 | 4.92 |
    | 2024-25 | 3.04 | 3.20 | 5.04 |
    | 2025-26 | 3.32 | 3.32 | 4.56 |

    A rating that starts every season from nothing is about half again as
    wrong about the next 500 possessions as one that remembers. The middle
    column is what a shorter history costs: a season that is the replay's
    first has no memory at all, so 2023-24 was measured no better than a
    reset until the five earlier seasons were put behind it, and 2025-26 --
    which already had three seasons behind it -- does not move.
    """
    grades = {(row['person_key'], row['game_key']): row for row in rows}
    seen = defaultdict(list)
    for record in records:
        seen[record['person_key']].append(record)
    squares, counted = 0.0, 0
    for person, appearances in seen.items():
        if eligible is not None and person not in eligible:
            continue
        if len(appearances) <= after:
            continue
        predicted = appearances[after - 1]['postgame_impact']
        offense = defense = made = allowed = exposure = 0.0
        for record in appearances[after:]:
            row = grades.get((person, record['game_key']))
            if row is None:
                continue
            offense += row['offense_net_points']
            defense += row['defense_net_points']
            made += row['offense_team_possessions']
            allowed += row['defense_team_possessions']
            exposure += record['exposure']
            if exposure >= window:
                break
        if exposure < window or made <= 0 or allowed <= 0:
            continue
        actual = rate(offense, made) + rate(defense, allowed)
        squares += (predicted - actual) ** 2
        counted += 1
    if not counted:
        return None, 0
    return (squares / counted) ** 0.5, counted


def estimate_accuracy(config=None):
    """What an estimated season's rating is worth, by kind of evidence.

    Taken from the fitted model's OWN held-out measurement
    (`src/nba/fit_player_impact.py`), so a page that shows an estimate can
    say how far it has been seen to land from the measurement it stands in
    for. The median of the held-out seasons, not the best of them.

    Returns {} where the model is not committed: a database with no
    estimated grades in it needs none, and an export must not fail for
    want of a number nothing will read.
    """
    try:
        settings = config if config is not None else player_impact.load()
    except (player_impact.PlayerImpactError, OSError, ValueError):
        return {}
    named = {'with_plus_minus': player_impact.ESTIMATED_WITH_PLUS_MINUS,
             'box_only': player_impact.ESTIMATED_FROM_BOX}
    out = {}
    for name, evidence in named.items():
        scores = (settings.get('validation') or {}).get(name) or []
        correlations = sorted(one['rating_correlation'] for one in scores
                              if one.get('rating_correlation') is not None)
        errors = sorted(one['rating_rmse_impact'] for one in scores
                        if one.get('rating_rmse_impact') is not None)
        if not correlations or not errors:
            continue
        out[evidence] = {
            'held_out_seasons': len(scores),
            'rating_correlation': _median(correlations),
            'rating_rmse_impact': _median(errors),
        }
    return out


def _bpm_accuracy(config=None):
    """What a season-level BPM grade has been measured to be worth.

    Reported A SIDE AT A TIME and never as one number, because the two are
    not close: offence comes back near 0.91 and defence near 0.69, and an
    average of the two would hide the half a reader should discount. These
    are correlations on the SEASON'S GRADE, not on the rating the replay
    builds out of it, which is a different and kinder statistic -- the
    numbers the other two tiers publish are on the rating, so the payload
    names these fields differently rather than letting them be compared.

    {} where the model is not committed, for the reason above.
    """
    try:
        settings = config if config is not None else bpm_impact.load()
    except (bpm_impact.BpmImpactError, OSError, ValueError):
        return {}
    validation = settings.get('validation') or {}
    out, seasons = {}, 0
    for side in sorted(bpm_impact.SIDES):
        scores = validation.get(side) or []
        correlations = sorted(one['correlation'] for one in scores
                              if one.get('correlation') is not None)
        errors = sorted(one['rmse'] for one in scores
                        if one.get('rmse') is not None)
        if not correlations or not errors:
            return {}
        seasons = max(seasons, len(scores))
        out[f'{side}_grade_correlation'] = _median(correlations)
        out[f'{side}_grade_rmse_impact'] = _median(errors)
    out['held_out_seasons'] = seasons
    # A season is ONE STEP here, and a page that did not say so would be
    # drawing a season-granularity rating the way it draws a nightly one.
    out['steps_per_season'] = 1
    return {bpm_impact.ESTIMATED_FROM_BPM: out}


def _median(ordered):
    middle = len(ordered) // 2
    if len(ordered) % 2:
        return ordered[middle]
    return (ordered[middle - 1] + ordered[middle]) / 2.0


def season_evidence(connection):
    """season -> the evidence its grades carry, for the whole archive.

    A season is measured or estimated, never both: the measured grades
    start where the estimates stop. Where a season somehow holds more than
    one kind, the WEAKEST is reported, because that is what a reader of the
    season's board would have to be told.
    """
    order = (player_impact.MEASURED,
             player_impact.ESTIMATED_WITH_PLUS_MINUS,
             player_impact.ESTIMATED_FROM_BOX,
             bpm_impact.ESTIMATED_FROM_BPM)
    found = {}
    rows = list(connection.execute(
        'SELECT DISTINCT season, evidence FROM player_net_points'))
    rows += list(connection.execute(
        'SELECT DISTINCT season, evidence FROM player_season_impact'))
    for season, evidence in rows:
        season = int(season)
        rank = order.index(evidence) if evidence in order else len(order)
        if season not in found or rank > found[season][0]:
            found[season] = (rank, evidence)
    return {season: evidence for season, (_, evidence) in found.items()}


def model_config(*, half_life=HALF_LIFE_POSSESSIONS, scale=DISPLAY_SCALE,
                 threshold=ELIGIBLE_MINUTES, first_season=FIRST_SEASON,
                 estimates=None):
    """The versioned settings a replay is reproducible from."""
    if estimates is None:
        # THE TWO CONFIGS ARE SEPARATE FILES and each is read by the
        # function that knows its shape: `estimate_accuracy` reads
        # `config/nba_player_impact.json`, `_bpm_accuracy` reads
        # `config/nba_bpm_impact.json`. Merged here, because what the
        # export publishes is one map of evidence to what it is worth.
        estimates = dict(estimate_accuracy())
        estimates.update(_bpm_accuracy())
    return {'half_life_possessions': half_life, 'display_scale': scale,
            'eligible_minutes': threshold, 'first_season': int(first_season),
            'appearance_first_season': APPEARANCE_FIRST_SEASON,
            'base': BASE_ELO, 'source': 'espn-analytics-net-points',
            'estimate_accuracy': estimates}


def register_model(connection, config, *, now=None, snapshot_id=None):
    """The model row this replay's rows belong to, by name."""
    stamp = (now or datetime.now(timezone.utc)).isoformat()
    body = json.dumps(config, sort_keys=True)
    existing = connection.execute(
        'SELECT model_id FROM rating_model WHERE name = ?',
        (MODEL_NAME,)).fetchone()
    if existing:
        connection.execute(
            'UPDATE rating_model SET config = ?, fitted_on = ?, '
            'snapshot_id = ? WHERE model_id = ?',
            (body, stamp, snapshot_id, existing[0]))
        return existing[0]
    cursor = connection.execute(
        'INSERT INTO rating_model (name, config, fitted_on, created_at, '
        'snapshot_id) VALUES (?, ?, ?, ?, ?)',
        (MODEL_NAME, body, stamp, stamp, snapshot_id))
    return cursor.lastrowid


def store(connection, model_id, records, rows, *, snapshot_id=None):
    """Replace this model's replay. A rebuild is the normal path."""
    connection.execute('DELETE FROM player_rating_game WHERE model_id = ?',
                       (model_id,))
    connection.execute('DELETE FROM player_rating WHERE model_id = ?',
                       (model_id,))
    connection.executemany(
        'INSERT INTO player_rating_game (person_key, game_key, model_id, '
        'season, game_date, offense_grade, defense_grade, game_grade, '
        'exposure, pregame_impact, postgame_impact, change) '
        'VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)',
        [(one['person_key'], one['game_key'], model_id, one['season'],
          one['game_date'], one['offense_grade'], one['defense_grade'],
          one['game_grade'], one['exposure'], one['pregame_impact'],
          one['postgame_impact'], one['change']) for one in records
         if one['game_key'] is not None])
    connection.executemany(
        'INSERT INTO player_rating (person_key, season, model_id, as_of, '
        'elo, impact_per_100, offense_per_100, defense_per_100, '
        'season_minutes, graded_games, graded_possessions, '
        'last_graded_game, status, snapshot_id) '
        'VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)',
        [(one['person_key'], one['season'], model_id, one['as_of'],
          one['elo'], one['impact_per_100'], one['offense_per_100'],
          one['defense_per_100'], one['season_minutes'],
          one['graded_games'], one['graded_possessions'],
          one['last_graded_game'], one['status'], snapshot_id)
         for one in rows])
    connection.commit()
    return dict(appearances=sum(1 for one in records
                                if one['game_key'] is not None),
                season_steps=sum(1 for one in records
                                 if one['game_key'] is None),
                snapshots=len(rows),
                people=len({one['person_key'] for one in records}))


def seasons_present(connection, first=FIRST_SEASON):
    """The seasons with grades stored, oldest first, from the fixed start.

    BOTH LAYERS, because both are the one replay. A database that has
    never been through `season_impact` simply has nothing in the second
    table and the walk starts where it always did.
    """
    rows = connection.execute(
        'SELECT DISTINCT season FROM player_net_points WHERE season >= ? '
        'UNION '
        'SELECT DISTINCT season FROM player_season_impact WHERE season >= ? '
        'ORDER BY season', (int(first), int(first)))
    return [int(one[0]) for one in rows]


def build(connection, *, seasons=None, now=None, config=None):
    """Replay every season of grades and store the result.

    One walk, oldest season first, with the accumulators carried across the
    boundary: that is the whole of "persist or replay across seasons".
    """
    settings = config or model_config()
    stamp = (now or datetime.now(timezone.utc)).isoformat()
    first = int(settings['first_season'])
    walk = seasons if seasons is not None else seasons_present(connection,
                                                               first)
    walk = [one for one in walk if int(one) >= first]
    snapshot_id = record_snapshot(
        connection, 'player_elo', stamp,
        source='player_net_points',
        source_revision=net_points.ARCHIVE_ROOT,
        notes=json.dumps(settings, sort_keys=True))
    model_id = register_model(connection, settings, now=now,
                              snapshot_id=snapshot_id)
    impacts = defaultdict(Impact)
    records, rows = [], []
    for season in walk:
        stored = net_points.season_rows(connection, season)
        coarse = season_impact.season_rows(connection, season)
        # ONE SEASON, ONE KIND OF EVIDENCE. Walking both would count the
        # season twice, and the two layers are built to be disjoint -- the
        # season-level one stops where our own box scores start -- so an
        # overlap is a loading mistake and not a case to average over.
        if stored and coarse:
            raise ValueError(
                f'Season {season} carries both {len(stored)} graded '
                f'appearances and {len(coarse)} season-level grades; one '
                'of the two layers was loaded over the other')
        if coarse:
            made, impacts = replay_seasons(
                coarse, half_life=settings['half_life_possessions'],
                impacts=impacts)
        else:
            made, impacts = replay(
                stored, half_life=settings['half_life_possessions'],
                impacts=impacts)
        records.extend(made)
        rows.extend(snapshots(
            made, season_minutes(connection, season), as_of=stamp,
            threshold=settings['eligible_minutes'],
            scale=settings['display_scale']))
    counts = store(connection, model_id, records, rows,
                   snapshot_id=snapshot_id)
    ranked = sum(1 for one in rows if one['status'] == RATED)
    return dict(seasons=[int(one) for one in walk], model_id=model_id,
                ranked=ranked, **counts)


def leaderboard(connection, season, *, limit=None, model_id=None,
                statuses=(RATED,)):
    """A season's rated players, best first, ties broken by person key.

    `statuses` widens it: the export asks for the provisional men as well,
    because a season two weeks old has nobody over the minutes cutoff and a
    page that drew nothing there would hide the layer for a month. They
    arrive carrying their own status, and it is the page's business to say
    so -- nothing here calls a provisional man ranked.
    """
    model = model_id
    if model is None:
        row = connection.execute(
            'SELECT model_id FROM rating_model WHERE name = ?',
            (MODEL_NAME,)).fetchone()
        if row is None:
            return []
        model = row[0]
    sql = ('SELECT person_key, elo, impact_per_100, offense_per_100, '
           '       defense_per_100, season_minutes, graded_games, '
           '       graded_possessions, status, last_graded_game, as_of '
           'FROM player_rating WHERE season = ? AND model_id = ? '
           '  AND status IN (%s) '
           'ORDER BY elo DESC, person_key'
           % ','.join('?' * len(statuses)))
    if limit:
        sql += ' LIMIT %d' % int(limit)
    names = ('person_key', 'elo', 'impact_per_100', 'offense_per_100',
             'defense_per_100', 'season_minutes', 'graded_games',
             'graded_possessions', 'status', 'last_graded_game', 'as_of')
    params = (int(season), model) + tuple(statuses)
    return [dict(zip(names, row))
            for row in connection.execute(sql, params)]


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--db', default=None)
    parser.add_argument('--seasons', default='',
                        help='comma-separated; the default is every season '
                             'with grades stored')
    args = parser.parse_args(argv)
    seasons = [int(one) for one in args.seasons.replace(' ', '').split(',')
               if one] or None
    connection = connect(args.db)
    try:
        report = build(connection, seasons=seasons)
    finally:
        connection.close()
    print('%d appearances and %d whole seasons replayed for %d people '
          'over %d-%d'
          % (report['appearances'], report['season_steps'],
             report['people'], min(report['seasons']),
             max(report['seasons'])))
    print('%d season rows, %d of them ranked'
          % (report['snapshots'], report['ranked']))
    return 0


if __name__ == '__main__':
    sys.exit(main())
