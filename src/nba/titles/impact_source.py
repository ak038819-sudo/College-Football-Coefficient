"""The impact pilot's inputs, taken from the database instead of a snapshot.

`scripts/backtest_nba_gm_impact.py` feeds `impact.season_trial` rows read
straight out of ESPN's published Parquet. That archive **begins in
2018-19**, which is why every Conqueror and EAN measurement in
`reports/nba_titles/` stands on eight seasons.

Eight seasons is not enough to calibrate a career-defining threshold, and
it is why both rules are flagged. Conqueror asks for an elite share of a
playoff run and the best observed is 50%, against an approved 86.5% that
nothing in eight seasons approaches; EAN's elite-game benchmark moves the
answer so much that the 90th, 85th and 80th percentiles give 0, 2 and 4
seasons that could clear the other gates.

**OUR OWN DATABASE HAS MORE.** `src/nba/player_impact.py` estimates a
grade for every APPEARANCE back to 2001-02, in the same unit and stored in
the same table as ESPN's own, and the pilot has never been able to see it
because it reads the archive rather than the table. That is 24 seasons
instead of 8, and it covers the Shaq, Duncan, Kobe and early LeBron
postseasons -- which is precisely where a postseason-dominance rule should
be calibrated.

This module turns stored grades back into the archive's own row shapes, so
`impact.season_trial` measures the wider sample with no change to the
measurement itself. It does not reach the seasons before 2001-02:
`src/nba/season_impact.py` grades those ONCE FOR THE WHOLE SEASON, and a
rule about how many PLAYOFF GAMES a man was elite in cannot be evaluated
where no playoff game has a grade. That boundary is reported rather than
worked around.

**WHAT IS MEASURED AND WHAT IS ESTIMATED IS CARRIED WITH THE ROWS.**
`evidence_of` returns the tier a season's grades stand on, and the
backtest records it beside every result. A Conqueror cutoff fitted on
estimated grades is a cutoff fitted on estimated grades, and nothing here
may let that be forgotten.
"""

from .. import player_impact

# The archive's own names for the two kinds of game the pilot reads, which
# are not ours: `game.season_type` says 'regular' and 'postseason'.
REGULAR = 'regular_season'
PLAYOFFS = 'playoffs'
SEASON_TYPE = {'regular': REGULAR, 'postseason': PLAYOFFS}

# The tiers, weakest last, as `player_elo.season_evidence` orders them. A
# season holding more than one is reported as the weakest, because that is
# what a reader of the result would have to be told.
TIERS = (player_impact.MEASURED,
         player_impact.ESTIMATED_WITH_PLUS_MINUS,
         player_impact.ESTIMATED_FROM_BOX)

# OUR OWN KEYS, NOT THE SOURCE'S IDS, and this is not a preference.
# `src/nba/player_impact.py` writes the literal string 'estimated' into
# `source_player_id`, `source_game_id` and `source_team_id`, deliberately:
# an estimate comes from no source row, and inventing an NBA id there
# would read as a crosswalk nobody can audit. So for seventeen of the
# twenty-four seasons there is no source id to key on at all, and a run
# that tried found one club in the league and refused the season.
#
# `person_key`, `game_key` and `team_key` are on every row of both tiers.
# The pilot treats all three as opaque strings, so they serve, and the
# crosswalk is then the identity map. The cost is that a result from this
# path cannot be joined to a Parquet run's output by NBA id; the summary
# says which path produced it.
SCHEDULE_SQL = """
SELECT g.game_key       AS game_id,
       g.season         AS season,
       g.season_type    AS season_type,
       g.home_team_key  AS home_team_id,
       g.away_team_key  AS away_team_id
  FROM game g
 WHERE g.season = :season AND g.season_type IN ('regular', 'postseason')
   AND g.completed = 1
   AND (:graded_only = 0
        OR EXISTS (SELECT 1 FROM player_net_points n
                    WHERE n.game_key = g.game_key))
 ORDER BY g.game_date, g.game_key
"""

GRADE_SQL = """
SELECT n.game_key            AS game_id,
       n.season              AS season,
       n.person_key          AS player_id,
       COALESCE(n.team_key,
                CASE WHEN n.home = 1 THEN g.home_team_key
                     ELSE g.away_team_key END) AS team_id,
       n.home                AS home,
       n.played              AS played,
       n.seconds_played      AS seconds_played,
       n.offense_net_points  AS o_net_pts,
       n.defense_net_points  AS d_net_pts,
       n.offense_team_possessions AS o_team_poss,
       n.defense_team_possessions AS d_team_poss
  FROM player_net_points n
  JOIN game g ON g.game_key = n.game_key
 WHERE n.season = ? AND g.season_type IN ('regular', 'postseason')
 ORDER BY g.game_date, n.game_key, n.person_key
"""


def seasons(connection):
    """Every season with per-appearance grades stored, oldest first.

    `player_season_impact` is deliberately NOT unioned in: its grades are
    one a season and this pilot counts games.
    """
    rows = connection.execute(
        'SELECT DISTINCT season FROM player_net_points ORDER BY season')
    return [int(one[0]) for one in rows]


def evidence_of(connection, season):
    """The tier a season's grades stand on, the weakest where it holds more.

    None where the season has no grade at all, which is not a tier.
    """
    rows = connection.execute(
        'SELECT DISTINCT evidence FROM player_net_points WHERE season = ?',
        (int(season),)).fetchall()
    found = [row[0] for row in rows]
    if not found:
        return None
    return max(found, key=lambda name: TIERS.index(name)
               if name in TIERS else len(TIERS))


def schedule(connection, season, *, graded_only=True):
    """The season's games, in the archive's own row shape.

    The two sides are the game's own `home_team_key` and `away_team_key`,
    which is what the grades carry in `team_key` as well, so a game's
    sides and its grades are named in one scheme. See the note above
    SCHEDULE_SQL for why it cannot be the source's ids.

    COMPLETED GAMES ONLY, either way. With the graded games alone that
    was implied -- nothing grades a game that has not been played -- and
    without it the whole schedule of a season in progress arrives with
    its unplayed fixtures in it, which read as 889 ungraded games in
    2026-27 rather than as a season two-thirds done.

    `graded_only=False` RETURNS THE WHOLE SCHEDULE, ungraded games
    included, and that is the difference between a shortfall the pilot can
    bound and one it cannot see. Sixteen of the twenty-four stored seasons
    are short of their own schedule by one to thirty-two games; with the
    graded games alone those games are simply absent, the game count comes
    out low, and `season_trial` refuses the season for a reason it cannot
    quantify. Handed the whole schedule, `inspect_games` REJECTS each
    ungraded game, `missing_sample_bound` bounds what it might have held
    from `official_logs` below, and the season gets a ranking with its
    uncertainty stated instead of no ranking at all.
    """
    out = []
    for row in connection.execute(SCHEDULE_SQL,
                                  {'season': int(season),
                                   'graded_only': 1 if graded_only else 0}):
        out.append({
            'game_id': row['game_id'],
            'season': int(row['season']),
            'game_type': SEASON_TYPE[row['season_type']],
            'home_team_id': row['home_team_id'],
            'away_team_id': row['away_team_id'],
        })
    return out


def grades(connection, season):
    """The season's stored grades, in the archive's own row shape.

    `home` and `played` come back as REAL BOOLEANS and not as the integers
    SQLite keeps them as. `impact.inspect_games` reads a game's two sides
    off `row["home"] is True` and `is False` wherever the schedule does not
    name them, and a 1 is not True to an identity test; the schedule above
    does name them, so nothing in this path depends on it today, which is
    exactly why it is worth saying out loud rather than leaving to a later
    reader to discover.
    """
    out = []
    for row in connection.execute(GRADE_SQL, (int(season),)):
        out.append({
            'game_id': row['game_id'],
            'season': int(row['season']),
            'player_id': row['player_id'],
            'team_id': row['team_id'],
            'home': bool(row['home']),
            'played': bool(row['played']),
            'seconds_played': row['seconds_played'],
            'o_net_pts': row['o_net_pts'],
            'd_net_pts': row['d_net_pts'],
            'o_team_poss': row['o_team_poss'],
            'd_team_poss': row['d_team_poss'],
        })
    return out


LOGS_SQL = """
SELECT pg.game_key AS game_id,
       pg.person_key AS player_id,
       pg.team_key   AS team_id,
       pg.minutes    AS min
  FROM person_game pg
  JOIN game g ON g.game_key = pg.game_key
 WHERE pg.season = ? AND pg.season_type = 'regular'
   AND pg.played = 1 AND pg.minutes > 0 AND g.completed = 1
 ORDER BY pg.game_key, pg.person_key
"""


def official_logs(connection, season):
    """Who played, and for how long, from OUR OWN box scores.

    `impact.missing_sample_bound` was written to take the NBA's own game
    logs as a ceiling on grades the Parquet path was missing. The database
    path has the same need and a nearer source: `person_game` carries
    minutes for every appearance of every completed game, graded or not.
    So an ungraded game is bounded by the appearances it actually held,
    which is the tightest honest bound available.

    `min` is MINUTES, not seconds, because that is the column name and the
    unit `missing_sample_bound` multiplies by 60.
    """
    out = []
    for row in connection.execute(LOGS_SQL, (int(season),)):
        out.append({
            'game_id': row['game_id'],
            'player_id': row['player_id'],
            'team_id': row['team_id'],
            'min': float(row['min']),
        })
    return out


EXPECTED_SQL = """
SELECT COUNT(*) AS games,
       (SELECT COUNT(DISTINCT team_key) FROM (
            SELECT home_team_key AS team_key FROM game
             WHERE season = ? AND season_type = 'regular'
               AND completed = 1
            UNION
            SELECT away_team_key AS team_key FROM game
             WHERE season = ? AND season_type = 'regular'
               AND completed = 1)) AS clubs
  FROM game
 WHERE season = ? AND season_type = 'regular' AND completed = 1
"""


def expected(connection, season):
    """`(regular games, clubs)` the season itself had, measured.

    NOT a table written down in code. The league had 29 clubs until
    2004-05 and played 990 games in the 2011-12 lockout, and a season in
    progress has fewer than either; a constant would have to be right
    about all of it, and would be wrong the first time the provider
    revised a schedule. Measured here, the guard says "the grades do not
    cover the season this database holds", which is the thing worth
    refusing on.

    COMPLETED GAMES ONLY, to match `schedule`. 2019-20 has three regular
    fixtures that were scheduled and never played, and counting them made
    the guard ask the grades to cover a game the league abandoned.
    """
    row = connection.execute(EXPECTED_SQL, (int(season),) * 3).fetchone()
    return int(row['games']), int(row['clubs'])


CROSSWALK_SQL = """
SELECT DISTINCT n.person_key AS nba_id,
       n.person_key          AS person_key,
       p.full_name           AS player
  FROM player_net_points AS n
  JOIN person AS p ON p.person_key = n.person_key
 ORDER BY n.person_key
"""


def crosswalk(connection):
    """NBA id -> our person, taken from the grades themselves.

    The Parquet path needs this handed to it as a CSV, and that CSV is not
    in the repository, which is the single reason the committed impact
    results cannot be reproduced from a checkout. This path has no such
    file to lose: the grades are already keyed by `person_key`, so the
    crosswalk is the identity map, carrying the NAME each key belongs to
    so a report can print it.

    The join can be an inner one without losing a grade:
    `player_net_points.person_key` is a real foreign key and
    `store.connect` turns the constraint on, so a grade cannot outlive its
    person. A key that somehow carried two names -- which the primary key
    on `person` forbids -- is dropped rather than guessed.
    """
    seen, duplicates = {}, set()
    for row in connection.execute(CROSSWALK_SQL):
        found = seen.get(row['nba_id'])
        if found is not None and found['person_key'] != row['person_key']:
            duplicates.add(row['nba_id'])
            continue
        seen[row['nba_id']] = {'nba_id': row['nba_id'],
                               'person_key': row['person_key'],
                               'player': row['player']}
    for key in duplicates:
        seen.pop(key, None)
    return [seen[key] for key in sorted(seen)], sorted(duplicates)


def season_inputs(connection, season, *, graded_only=True):
    """`(schedule, grades, evidence)` for one season, or None where none.

    `graded_only=False` hands back the whole schedule; see `schedule`.
    """
    tier = evidence_of(connection, season)
    if tier is None:
        return None
    return (schedule(connection, season, graded_only=graded_only),
            grades(connection, season), tier)
