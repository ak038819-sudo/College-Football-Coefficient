"""The people layer as the page reads it: an index, and a file per player.

ONE FILE PER PLAYER, not a shard holding dozens of them. The archive has
2,635 players, so a file each is 2,635 files and a reader who opens a player
page fetches exactly his own — about 30 KB, a third of that over the wire.
The football archive sharded its 99,813 people because a file each was out of
the question; at this size sharding would mean fetching a megabyte to read
one career.

ONE CACHE TOKEN FOR THE WHOLE LAYER, for the reason the game layer has one
per season: the path is derived by the page from the player's own id, so the
manifest does not name 2,635 files. The index carries its own token, because
it is the one file a reader fetches before knowing which player he wants.

WHAT A PAGE MAY SAY, AND WHAT IT MAY NOT. Three things in the payload exist
so that a page can be honest about the archive rather than about the sport:

- `first` and `last` are the first and last season the ARCHIVE has him
  playing, which for a man who debuted in 1996 is 2002. The page says "in
  this archive" rather than implying a rookie year.
- `fg` on a season row is the feed's own count of games played, and `mf`
  whether it agrees with the number of lines stored. They disagree for 1,006
  of the 12,819 regular seasons the feed carries a count for — 966 where it
  counts more and 40 where it counts fewer, 876 of them before 2015 and 870
  by one or two games. A page shows the archive's count and says the feed
  disagrees, rather than quietly choosing one or claiming the disagreement
  runs one way.
- `al` holds the other provider ids that belong to the same man. Six players
  have one. Nothing is summed across it: the page links the two careers and
  says the record is split.
"""

import json
import sqlite3
from collections import defaultdict

from . import player_elo

# The season types a line can carry, in the order a page prints them. The
# payload holds the index, not the word. The play-in is its own type because
# the archive's own schedule treats it as one, and the Cup final is its own
# for the same reason: the archive keeps it out of won-lost records, so a
# page may not fold it into a man's regular season either. A line's type is
# the SCHEDULE's and not the box feed's, which calls the Cup final a
# regular-season game -- see `people.known_games`.
SEASON_TYPES = ('regular', 'postseason', 'playin', 'cup_final')

# The counted columns, in the order both the season rows and the game rows
# carry them. THIS TUPLE IS THE CONTRACT: the page reads them by position, so
# the order is not cosmetic and a column may not be inserted in the middle.
COUNTS = ('points', 'rebounds', 'offensive_rebounds', 'defensive_rebounds',
          'assists', 'steals', 'blocks', 'turnovers', 'fouls',
          'field_goals_made', 'field_goals_attempted', 'threes_made',
          'threes_attempted', 'free_throws_made', 'free_throws_attempted',
          'plus_minus')

PERSON_SQL = """
    SELECT person_key, athlete_id, full_name, display_name, short_name,
           position, position_short, jersey, height_inches, weight_pounds,
           date_of_birth, birth_city, birth_state, birth_country,
           draft_year, draft_round, draft_selection, experience_years,
           first_season, last_season
      FROM person
     ORDER BY athlete_id
"""
SEASON_SQL = """
    SELECT person_key, season, season_type, team_key, games, starts, minutes,
           points, rebounds, offensive_rebounds, defensive_rebounds, assists,
           steals, blocks, turnovers, fouls, field_goals_made,
           field_goals_attempted, threes_made, threes_attempted,
           free_throws_made, free_throws_attempted, plus_minus, feed_games,
           matches_feed
      FROM person_season
     ORDER BY person_key, season, season_type
"""
GAME_SQL = """
    SELECT g.person_key, g.game_key, g.season, g.season_type, g.game_date,
           g.team_key, g.opponent_key, g.home_away, g.started, g.minutes,
           g.points, g.rebounds, g.offensive_rebounds, g.defensive_rebounds,
           g.assists, g.steals, g.blocks, g.turnovers, g.fouls,
           g.field_goals_made, g.field_goals_attempted, g.threes_made,
           g.threes_attempted, g.free_throws_made, g.free_throws_attempted,
           g.plus_minus
      FROM person_game g
     WHERE g.played = 1
     ORDER BY g.person_key, g.season, g.game_date, g.game_key
"""
ALIAS_SQL = 'SELECT person_key, other_key FROM person_alias'

# The career honours, optional in exactly the way the ratings below are: a
# database whose awards loader has never run has no rows here and the player
# files then carry no `aw` key at all. SORTED BY SEASON, NEWEST FIRST,
# because that is the order a page draws a career in.
AWARD_SQL = """
    SELECT person_key, award, season
      FROM person_award
     ORDER BY person_key, season DESC, award
"""

# The Player Elo snapshots and the replay behind them, both optional: a
# database whose replay has never run simply has no rows here, and the
# player files then carry no rating keys at all. Older files without them
# must keep rendering, which is why these are named keys and not new
# positions in the arrays above.
RATING_SQL = """
    SELECT r.person_key, r.season, r.elo, r.impact_per_100,
           r.offense_per_100, r.defense_per_100, r.season_minutes,
           r.graded_games, r.graded_possessions, r.status,
           r.last_graded_game, r.as_of
      FROM player_rating r
      JOIN rating_model m ON m.model_id = r.model_id
     WHERE m.name = ?
     ORDER BY r.person_key, r.season
"""
REPLAY_SQL = """
    SELECT p.person_key, p.season, p.game_key, p.game_date, p.game_grade,
           p.exposure, p.pregame_impact, p.postgame_impact, p.change
      FROM player_rating_game p
      JOIN rating_model m ON m.model_id = p.model_id
     WHERE m.name = ?
     ORDER BY p.person_key, p.season, p.game_date, p.game_key
"""


def has_people(connection):
    """Whether this database carries the people layer at all.

    An export taken before the loader has run must say the layer is absent
    rather than publish 2,635 empty files, which is the rule the game layer
    follows: a page learns the layer is missing from the manifest, not from
    an empty file it has already fetched.
    """
    return connection.execute(
        'SELECT 1 FROM person_game LIMIT 1').fetchone() is not None


def short_id(key):
    """`nba:espn:player:1966` as the integer 1966.

    The payload and the route carry the provider's id rather than the whole
    key, for the reason the game layer carries a short game id: 2,635 copies
    of `nba:espn:player:` in one index is 44 KB of prefix.
    """
    if key is None:
        return None
    try:
        return int(str(key).rsplit(':', 1)[-1])
    except ValueError:
        return None


def _number(value):
    """A JSON number, or None. Integers stay integers, so that a payload
    does not carry `30.0` where the box score said 30."""
    if value is None:
        return None
    if isinstance(value, float) and value.is_integer():
        return int(value)
    return value


def _type_index(name):
    try:
        return SEASON_TYPES.index(name)
    except ValueError:
        return None


def bio(row):
    """A player's own details, with nothing absent invented.

    Keys are short because every one of them appears 2,635 times across the
    index and the detail files: `n` name, `p` position, `j` jersey, `h`
    height in inches, `w` pounds, `b` date of birth, `c` birthplace, `d`
    draft, `x` seasons of experience.
    """
    place = [row['birth_city'], row['birth_state'], row['birth_country']]
    draft = [row['draft_year'], row['draft_round'], row['draft_selection']]
    entry = dict(i=row['athlete_id'],
                 n=row['full_name'],
                 s=row['short_name'] or row['display_name'],
                 p=row['position'],
                 pa=row['position_short'],
                 j=row['jersey'],
                 h=row['height_inches'],
                 w=row['weight_pounds'],
                 b=row['date_of_birth'],
                 x=row['experience_years'],
                 first=row['first_season'],
                 last=row['last_season'])
    if any(part for part in place):
        entry['c'] = [part or None for part in place]
    if row['draft_year'] is not None:
        entry['d'] = draft
    return {key: value for key, value in entry.items() if value is not None}


def season_row(row):
    """One season with one club: `[season, type, team, games, starts, min,
    ...counts, feed games, matches]`."""
    return ([row['season'], _type_index(row['season_type']),
             short_id(row['team_key']), row['games'], row['starts'],
             _number(row['minutes'])]
            + [_number(row[name]) for name in COUNTS]
            + [row['feed_games'], row['matches_feed']])


def game_row(row):
    """One game: `[game, date, team, opponent, home, started, min,
    ...counts]`.

    The date is the whole date rather than a day within the season, because a
    season straddles two calendar years and a page that prints "01-20" has to
    know which of them it is in to say so.
    """
    return ([short_id(row['game_key']), row['game_date'],
             short_id(row['team_key']), short_id(row['opponent_key']),
             1 if row['home_away'] == 'home' else 0,
             row['started'], _number(row['minutes'])]
            + [_number(row[name]) for name in COUNTS])


def rating_row(row):
    """One season's rating: `[season, elo, impact, off, def, min, games,
    poss, status]`.

    Rounded for the wire at three decimals, one more than any page draws,
    for the reason `export._round` gives.
    """
    return [row['season'], _round(row['elo'], 1),
            _round(row['impact_per_100']), _round(row['offense_per_100']),
            _round(row['defense_per_100']), _round(row['season_minutes'], 1),
            row['graded_games'], _round(row['graded_possessions'], 1),
            row['status']]


def replay_row(row):
    """One graded game: `[game, date, grade, exposure, before, after,
    change]`.

    **`before` IS NULL FOR A FIRST GRADE, NOT 1500.** The rating did not
    exist before it, and a page that drew 1500 there would show a player
    arriving at exactly average and then moving, which never happened.
    """
    return [short_id(row['game_key']), row['game_date'],
            _round(row['game_grade']), _round(row['exposure'], 1),
            _round(row['pregame_impact']), _round(row['postgame_impact']),
            _round(row['change'])]


def _round(value, digits=3):
    if value is None:
        return None
    return round(float(value), digits)


def ratings(connection, model_name):
    """(snapshots, replay) per person, or two empty maps.

    One pass over each table, for the reason `build` gives: a query per
    player is what makes an export take minutes.
    """
    snapshots = defaultdict(list)
    replay = defaultdict(lambda: defaultdict(list))
    try:
        rows = connection.execute(RATING_SQL, (model_name,)).fetchall()
        games = connection.execute(REPLAY_SQL, (model_name,)).fetchall()
    except sqlite3.OperationalError:
        # A database from before schema 5 has neither table. The layer is
        # absent, which is a fact to report, not an error to raise.
        return {}, {}
    for row in rows:
        snapshots[row['person_key']].append(rating_row(row))
    for row in games:
        replay[row['person_key']][row['season']].append(replay_row(row))
    return snapshots, replay


def awards(connection):
    """`{person key: [[award, year], ...]}`, or an empty map.

    The award's NAME is spelled out in each payload rather than indexed
    against a vocabulary in the index file, because a player's file is
    fetched on its own: a page opened straight at a player must be able to
    draw his badges without first fetching a list of every honour the league
    has ever given. It costs about 200 bytes in the 830 files that have one.
    """
    found = defaultdict(list)
    try:
        rows = connection.execute(AWARD_SQL).fetchall()
    except sqlite3.OperationalError:
        # A database from before schema 6 has no such table. The layer is
        # absent, which is a fact to report, not an error to raise.
        return {}
    for row in rows:
        found[row['person_key']].append([row['award'], row['season']])
    return found


def build(connection):
    """The whole people layer as `(index, {athlete id: detail})`, or None.

    One pass over each table rather than a query per player: 2,635 queries
    for the seasons and 2,635 more for the games is the shape that makes an
    export take minutes instead of seconds.
    """
    if not has_people(connection):
        return None
    people = {row['person_key']: row for row in
              connection.execute(PERSON_SQL)}
    aliases = defaultdict(list)
    for row in connection.execute(ALIAS_SQL):
        other = short_id(row['other_key'])
        if other is not None:
            aliases[row['person_key']].append(other)
    seasons = defaultdict(list)
    for row in connection.execute(SEASON_SQL):
        if row['person_key'] in people:
            seasons[row['person_key']].append(season_row(row))
    games = defaultdict(lambda: defaultdict(list))
    for row in connection.execute(GAME_SQL):
        if row['person_key'] not in people:
            continue
        key = (row['season'], _type_index(row['season_type']))
        games[row['person_key']][key].append(game_row(row))
    snapshots, replay = ratings(connection, player_elo.MODEL_NAME)
    honours = awards(connection)
    index, detail = [], {}
    for key, row in people.items():
        athlete_id = row['athlete_id']
        own = bio(row)
        played = sum(entry[3] for entry in seasons[key]
                     if entry[1] == 0)
        points = sum(entry[6] or 0 for entry in seasons[key]
                     if entry[1] == 0)
        # THE INDEX IS A SEARCH LIST, not a statistics table: name, position,
        # the span the archive has and enough to sort by. Everything else is
        # in the player's own file, which is fetched when he is opened.
        entry = [athlete_id, own['n'], own.get('pa'), row['first_season'],
                 row['last_season'], played, points]
        index.append(entry)
        payload = dict(b=own, s=seasons[key])
        log = [[season, season_type, rows]
               for (season, season_type), rows
               in sorted(games[key].items())]
        if log:
            payload['g'] = log
        if aliases[key]:
            payload['al'] = sorted(aliases[key])
        # The rating, where there is one. A player with no graded game has
        # no keys at all rather than a null rating, so a page can tell
        # "unavailable" from "we have not replayed this season".
        if snapshots.get(key):
            payload['r'] = snapshots[key]
        if replay.get(key):
            payload['rg'] = [[season, rows] for season, rows
                             in sorted(replay[key].items())]
        # The honours, where there are any. A man with none has no key at
        # all rather than an empty list, so a page can tell "he won nothing"
        # from "this export was taken before the honours were loaded".
        if honours.get(key):
            payload['aw'] = honours[key]
        detail[athlete_id] = payload
    index.sort(key=lambda entry: (entry[1] or '', entry[0]))
    return dict(count=len(index), types=list(SEASON_TYPES),
                players=index), detail


# ------------------------------------------------------------ the squads
#
# A CLUB'S SQUAD FOR ONE SEASON, derived from the player files just built
# and from nothing else. Every number in a roster row is already in this
# layer -- a man's season line names the club he played it for and his
# rating snapshot names what he was worth -- but it is in 3,705 files, one
# per player, and a club page cannot fetch 3,705 files to list fifteen men.
# So the same rows are written a second time, indexed by club instead of by
# player, which is the two-axis trick the football team pages use.
#
# POSITION AND JERSEY ARE FROM HIS PROFILE AND NOT FROM THAT SEASON. The
# archive stores neither per season, so a 2005 roster carries the number he
# is on record with rather than the one he wore then, and the page says so.

# The counted columns a roster row carries, in order. A SUBSET of COUNTS and
# deliberately not all of it: the eight the page does not draw would be a
# third again of every file for a column nobody reads. The three shooting
# pairs are here because the slash line is taken from the counts and never
# from a stored percentage -- the rule the player pages already follow.
ROSTER_COUNTS = ('points', 'rebounds', 'assists',
                 'field_goals_made', 'field_goals_attempted',
                 'threes_made', 'threes_attempted',
                 'free_throws_made', 'free_throws_attempted')

# A rating's status as an index, the way a season type is one. `None` is a
# man with no rating for that season at all, which is not the same as a
# provisional one and must not draw as one.
ROSTER_STATUSES = ('rated', 'provisional')

# Which season type a squad is read off. THE REGULAR SEASON, because a
# roster is who played for the club and a postseason line would list only
# the men who reached it -- and adding the two would double-count a man's
# games.
REGULAR_TYPE = SEASON_TYPES.index('regular')

# Where each thing sits in the positional rows `season_row` and
# `rating_row` write. Named rather than spelled as digits at the point of
# use, because those two layouts are the contract and a reader of this file
# should be able to see which part of them is being read.
_SEASON_FIELDS = ('season', 'type', 'team', 'games', 'starts', 'minutes')
_SEASON_COUNT_BASE = len(_SEASON_FIELDS)
_RATING_ELO = 1
_RATING_STATUS = 8

# Where the minutes sit in a ROSTER row, which is a layout of its own: id,
# name, position and jersey come before the three figures a season line
# starts with. Spelled out rather than borrowed from the season layout,
# which happens to agree today and is not the same contract.
ROSTER_MINUTES = 6


def _status_index(name):
    try:
        return ROSTER_STATUSES.index(name)
    except ValueError:
        return None


def roster_row(athlete_id, own, season, rating):
    """One man on one club in one season.

    `[id, name, position, jersey, games, starts, minutes, ...ROSTER_COUNTS,
    elo, status]`, where `season` is a `season_row` and `rating` a
    `rating_row` for the same season or None.

    AN ABSENT COUNT STAYS ABSENT. A man the box feed has no assists for is
    not a man with no assists, and writing 0 here would make the page draw
    a measurement nobody took -- the rule the rest of this layer keeps.
    """
    counts = [season[_SEASON_COUNT_BASE + COUNTS.index(name)]
              for name in ROSTER_COUNTS]
    return ([athlete_id, (own or {}).get('n'), (own or {}).get('pa'),
             (own or {}).get('j'),
             season[_SEASON_FIELDS.index('games')],
             season[_SEASON_FIELDS.index('starts')],
             season[_SEASON_FIELDS.index('minutes')]]
            + counts
            + [None if rating is None else rating[_RATING_ELO],
               None if rating is None
               else _status_index(rating[_RATING_STATUS])])


def rosters(players, seasons=None):
    """`{season: {team id: [roster rows]}}` over the player payloads built.

    `players` is `build`'s own second half, so the one-off that rebuilds
    these files from an export already on disk feeds this the same shape the
    export does and cannot drift from it.

    ORDERED BY FLOOR TIME, most first, with the name breaking a tie. The
    page sorts on every column, so this order is only what a reader sees
    first -- and the rotation is the honest answer to "who plays for this
    club", where alphabetical would put the fifteenth man above the best
    one. A man with no minutes recorded sorts last rather than as zero.
    """
    wanted = None if seasons is None else {int(one) for one in seasons}
    out = {}
    for athlete_id, payload in (players or {}).items():
        own = payload.get('b') or {}
        rated = {row[0]: row for row in (payload.get('r') or [])}
        for season in payload.get('s') or []:
            if season[_SEASON_FIELDS.index('type')] != REGULAR_TYPE:
                continue
            year = season[_SEASON_FIELDS.index('season')]
            if wanted is not None and year not in wanted:
                continue
            team = season[_SEASON_FIELDS.index('team')]
            if team is None:
                continue
            squad = out.setdefault(year, {}).setdefault(str(team), [])
            squad.append(roster_row(athlete_id, own, season,
                                    rated.get(year)))
    minutes = ROSTER_MINUTES
    for squads in out.values():
        for squad in squads.values():
            squad.sort(key=lambda row: (
                0 if isinstance(row[minutes], (int, float)) else 1,
                -(row[minutes] if isinstance(row[minutes], (int, float))
                  else 0),
                row[1] or ''))
    return out


def roster_body(season, squads):
    """One season's squads, as the page's own global expects them."""
    return json.dumps(dict(season=season, teams=squads),
                      separators=(',', ':'), sort_keys=True)


def roster_file(season, squads):
    """The whole text of one season's squad file.

    The file's BYTES live in one function because its cache token is a hash
    of them: the export writes these from the database and a one-off
    rebuilds them from an export on disk, and a token that differed between
    the two would name a URL no cache could match.
    """
    return ('window.NBA_ROSTERS=(window.NBA_ROSTERS||{});'
            f'window.NBA_ROSTERS[{season}]='
            f'{roster_body(season, squads)};\n')


def coverage(connection):
    """What the layer carries, for the export's own summary line."""
    row = connection.execute(
        'SELECT (SELECT COUNT(*) FROM person) AS people,'
        '       (SELECT COUNT(*) FROM person_game WHERE played = 1) AS games,'
        '       (SELECT COUNT(*) FROM person_season) AS seasons,'
        '       (SELECT COUNT(*) FROM person_alias) AS aliases,'
        '       (SELECT COUNT(*) FROM person_season WHERE matches_feed = 0)'
        '           AS mismatched').fetchone()
    return dict(row) if row else {}


def body(payload):
    """One player's file, as the page's own global expects it."""
    return json.dumps(payload, separators=(',', ':'), sort_keys=True)
