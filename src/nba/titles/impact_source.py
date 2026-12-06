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

SCHEDULE_SQL = """
SELECT g.provider_id   AS game_id,
       g.season        AS season,
       g.season_type   AS season_type,
       g.home_team_id  AS espn_home,
       g.away_team_id  AS espn_away,
       (SELECT n.source_team_id FROM player_net_points n
         WHERE n.game_key = g.game_key AND n.home = 1 LIMIT 1) AS home_team_id,
       (SELECT n.source_team_id FROM player_net_points n
         WHERE n.game_key = g.game_key AND n.home = 0 LIMIT 1) AS away_team_id
  FROM game g
 WHERE g.season = ? AND g.season_type IN ('regular', 'postseason')
   AND EXISTS (SELECT 1 FROM player_net_points n
                WHERE n.game_key = g.game_key)
 ORDER BY g.game_date, g.provider_id
"""

GRADE_SQL = """
SELECT g.provider_id         AS game_id,
       n.season              AS season,
       n.source_player_id    AS player_id,
       n.source_team_id      AS team_id,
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
 ORDER BY g.game_date, g.provider_id, n.source_player_id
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


def schedule(connection, season):
    """The season's graded games, in the archive's own row shape.

    **THE CLUB IDS ARE THE SOURCE'S, NOT ESPN'S.** The pilot matches a
    game's two sides against the `team_id` on each grade row, and those are
    the NBA's own ids; ESPN's integer would never match one. They are read
    off the grades rather than translated, so a game whose grades name a
    club our map does not carry simply has no side rather than a wrong one
    -- which `impact.inspect_games` already rejects and counts.
    """
    out = []
    for row in connection.execute(SCHEDULE_SQL, (int(season),)):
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


EXPECTED_SQL = """
SELECT COUNT(*) AS games,
       (SELECT COUNT(DISTINCT team_key) FROM (
            SELECT home_team_key AS team_key FROM game
             WHERE season = ? AND season_type = 'regular'
            UNION
            SELECT away_team_key AS team_key FROM game
             WHERE season = ? AND season_type = 'regular')) AS clubs
  FROM game
 WHERE season = ? AND season_type = 'regular'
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
    """
    row = connection.execute(EXPECTED_SQL, (int(season),) * 3).fetchone()
    return int(row['games']), int(row['clubs'])


CROSSWALK_SQL = """
SELECT DISTINCT n.source_player_id AS nba_id,
       n.person_key               AS person_key,
       p.full_name                AS player
  FROM player_net_points AS n
  JOIN person AS p ON p.person_key = n.person_key
 ORDER BY n.source_player_id
"""


def crosswalk(connection):
    """NBA id -> our person, taken from the grades themselves.

    The Parquet path needs this handed to it as a CSV, and that CSV is not
    in the repository, which is the single reason the committed impact
    results cannot be reproduced from a checkout. The database already
    holds the join: `player_net_points` carries both the source's player
    id and the `person_key` the importer resolved it to. So the database
    path needs no such file, and its run is reproducible from the archive
    the refresh builds.

    A source id resolved to two people is NOT returned. It cannot happen
    through `net_points`, which keys on the pair, but a crosswalk that
    silently kept one of two would attribute a career to the wrong man and
    raise nothing, so it is refused here instead.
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


def season_inputs(connection, season):
    """`(schedule, grades, evidence)` for one season, or None where none."""
    tier = evidence_of(connection, season)
    if tier is None:
        return None
    return schedule(connection, season), grades(connection, season), tier
