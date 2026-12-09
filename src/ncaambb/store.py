"""Basketball database: connection, migration and idempotent loaders.

Every loader is safe to run twice. Repeated ingestion of the same snapshot must
leave the same rows, because a refresh re-reads windows it has already seen and
a resumed run re-reads the window it died in.

Missing provider values are stored as NULL. A score, a minute count and a
tip-off time are never defaulted to zero, because a zero is a measurement and
an absence is not.
"""

import json
import re
import sqlite3
from datetime import datetime, timezone
from pathlib import Path

from .coverage import classify_game, recorded_points
from .games import game_day, playing_day, start_moment
from .identity import entity_key, season_label

SCHEMA_VERSION = 6
DEFAULT_PATH = Path('db/ncaambb.db')
SCHEMA_SQL = Path(__file__).with_name('schema.sql')


def connect(path=None):
    """Open the basketball database, creating and migrating it if needed.

    The path is resolved inside the function, never as a def-time default, so a
    test that points this at a temporary file actually redirects it.
    """
    target = Path(path) if path is not None else DEFAULT_PATH
    if target != Path(':memory:'):
        target.parent.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(str(target))
    connection.row_factory = sqlite3.Row
    connection.execute('PRAGMA foreign_keys = ON')
    migrate(connection)
    return connection


def migrate(connection):
    """Apply the schema. Idempotent: every statement is CREATE IF NOT EXISTS.

    CREATE IF NOT EXISTS brings a missing TABLE forward but not a missing
    COLUMN, so a column added to an existing table is added here by hand.
    Version 3 added `game.playing_date` and `game.start_at_utc`;
    version 4 added `snapshot.data_fetched_at`; version 6 added
    `game.espn_event_id` and the `game_play` table.

    A database from a FUTURE version is refused rather than written to, because
    this code cannot know what that version changed.
    """
    connection.executescript(SCHEMA_SQL.read_text(encoding='utf-8'))
    add_missing_columns(connection)
    row = connection.execute('SELECT version FROM schema_version').fetchone()
    if row is None:
        connection.execute('INSERT INTO schema_version (version) VALUES (?)',
                           (SCHEMA_VERSION,))
    elif row['version'] > SCHEMA_VERSION:
        raise RuntimeError(f'Database is at schema version {row["version"]}, '
                           f'this code expects {SCHEMA_VERSION}')
    elif row['version'] < SCHEMA_VERSION:
        connection.execute('UPDATE schema_version SET version = ?',
                           (SCHEMA_VERSION,))
    connection.commit()
    return SCHEMA_VERSION


# Columns added to a table that already existed, with the version that added
# them. The values are left NULL: a reload from the raw cache fills them, and
# inventing a day for a row this code has not read is exactly the kind of guess
# the rest of this module refuses to make.
ADDED_COLUMNS = {'game': (('playing_date', 'TEXT'), ('start_at_utc', 'TEXT'),
                          ('espn_event_id', 'INTEGER')),
                 'snapshot': (('data_fetched_at', 'TEXT'),),
                 'team': (('logo_id', 'INTEGER'),)}


def add_missing_columns(connection):
    """Add any column the schema declares and an older database lacks."""
    added = []
    for table, columns in ADDED_COLUMNS.items():
        present = {row['name'] for row in
                   connection.execute(f'PRAGMA table_info({table})')}
        if not present:
            continue
        for name, kind in columns:
            if name not in present:
                connection.execute(
                    f'ALTER TABLE {table} ADD COLUMN {name} {kind}')
                added.append(f'{table}.{name}')
    return added


def record_snapshot(connection, kind, retrieved_at, *, season=None,
                    data_fetched_at=None, source_revision=None, requests=0,
                    retries=0, rows_seen=0, notes=None):
    """Register an ingestion run and return its id.

    `retrieved_at` is when this row was written. `data_fetched_at` is when the
    provider actually answered, which is older whenever the run read the cache
    instead of asking. Left NULL when the cache does not record its own age.
    """
    cursor = connection.execute(
        'INSERT INTO snapshot (kind, season, retrieved_at, data_fetched_at,'
        ' source_revision, requests, retries, rows_seen, notes)'
        ' VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)',
        (kind, season, retrieved_at, data_fetched_at, source_revision,
         requests, retries, rows_seen, notes))
    connection.commit()
    return cursor.lastrowid


def _text(value):
    """Keep a missing value missing rather than turning it into a string."""
    return value if isinstance(value, str) and value else None


# The provider serves a school's mark from its own CDN, at several sizes, in a
# light and a dark cut:
#   https://cdn.collegefootballdata.com/cbb-logos/96/2561.png
#   https://cdn.collegefootballdata.com/cbb-logos-dark/96/2561.png
# Only the id is stored. The size this site wants is a decision for the fetch
# (src/ncaambb/fetch_logos.py), and banking a 96px URL here would freeze that
# choice into every row of the database.
LOGO_URL = re.compile(r'/cbb-logos/\d+/(\d+)\.png$')


def logo_id(team):
    """The id the provider files this school's mark under, or None.

    Read from the LIGHT cut alone. The dark URL carries the same id, but
    matching either would mean a feed that one day sends only a dark mark
    records an id this site then fetches a light file for and does not find.
    Measured 2026-11-04: all 365 Division I schools carry both cuts.
    """
    for url in team.get('logos') or []:
        if not isinstance(url, str):
            continue
        found = LOGO_URL.search(url)
        if found:
            return int(found.group(1))
    return None


def upsert_teams(connection, teams, *, snapshot_id=None):
    """Store team identities. Re-running updates names and leaves keys alone."""
    stored = 0
    for team in teams:
        key = entity_key('team', team['id'])
        connection.execute(
            'INSERT INTO team (team_key, provider_id, school, mascot,'
            ' abbreviation, display_name, short_name, primary_color,'
            ' secondary_color, current_venue, current_city, current_state,'
            ' logo_id, first_seen_snapshot, last_seen_snapshot)'
            ' VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)'
            ' ON CONFLICT(team_key) DO UPDATE SET'
            '   school = excluded.school, mascot = excluded.mascot,'
            '   abbreviation = excluded.abbreviation,'
            '   display_name = excluded.display_name,'
            '   short_name = excluded.short_name,'
            '   primary_color = excluded.primary_color,'
            '   secondary_color = excluded.secondary_color,'
            '   current_venue = excluded.current_venue,'
            '   current_city = excluded.current_city,'
            '   current_state = excluded.current_state,'
            '   logo_id = COALESCE(excluded.logo_id, team.logo_id),'
            '   last_seen_snapshot = excluded.last_seen_snapshot',
            (key, team['id'], _text(team.get('school')) or str(team['id']),
             _text(team.get('mascot')), _text(team.get('abbreviation')),
             _text(team.get('displayName')), _text(team.get('shortDisplayName')),
             _text(team.get('primaryColor')), _text(team.get('secondaryColor')),
             _text(team.get('currentVenue')), _text(team.get('currentCity')),
             _text(team.get('currentState')), logo_id(team),
             snapshot_id, snapshot_id))
        stored += 1
    connection.commit()
    return stored


def upsert_team_seasons(connection, season, teams, *, division_one=True,
                        snapshot_id=None):
    """Record which teams belong to a season, and whether they are Division I."""
    label = season_label(season)
    for team in teams:
        key = entity_key('team', team['id'])
        connection.execute(
            'INSERT INTO team_season (team_key, season, season_label,'
            ' conference_id, conference, division_one, snapshot_id)'
            ' VALUES (?, ?, ?, ?, ?, ?, ?)'
            ' ON CONFLICT(team_key, season) DO UPDATE SET'
            '   conference_id = excluded.conference_id,'
            '   conference = excluded.conference,'
            '   division_one = excluded.division_one,'
            '   snapshot_id = excluded.snapshot_id',
            (key, season, label, team.get('conferenceId'),
             _text(team.get('conference')), 1 if division_one else 0,
             snapshot_id))
    connection.commit()
    return len(teams)


def placeholder_teams(games, known_ids):
    """Teams that appear only as an opponent, so games can reference them.

    A non-Division I opponent is never in `/teams`, but its games are retained,
    and a game row must still point at a real team. The placeholder carries the
    provider's own name for the side and nothing invented.
    """
    missing = {}
    for game in games:
        for side, name in (('homeTeamId', 'homeTeam'), ('awayTeamId', 'awayTeam')):
            identifier = game.get(side)
            if type(identifier) is not int or identifier in known_ids:
                continue
            missing.setdefault(identifier, dict(id=identifier,
                                                school=_text(game.get(name))
                                                or f'Team {identifier}'))
    return list(missing.values())


def upsert_games(connection, games, division_one_ids, *, snapshot_id=None):
    """Store games with their rating eligibility and the reasons against it."""
    members = set(division_one_ids)
    for game in games:
        verdict = classify_game(game, members)
        day = game_day(game)
        if day is None:
            raise ValueError(f'Game {game.get("id")} has no usable start date')
        night = playing_day(game)
        moment = start_moment(game)
        # A 0 from the provider on a game nobody has played is an absence, and
        # it is turned back into one here rather than at every reader.
        home_points, away_points = recorded_points(game)
        season = game['season']
        connection.execute(
            'INSERT INTO game (game_key, provider_id, season, season_label,'
            ' season_type, tournament, status, start_date, start_date_utc,'
            ' playing_date, start_at_utc,'
            ' start_time_tbd, neutral_site, conference_game, home_team_key,'
            ' away_team_key, home_points, away_points, home_period_points,'
            ' away_period_points, venue_id, venue, city, state, attendance,'
            ' rateable, division_one, exclusions, snapshot_id)'
            ' VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,'
            ' ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)'
            ' ON CONFLICT(game_key) DO UPDATE SET'
            '   status = excluded.status, start_date = excluded.start_date,'
            '   start_date_utc = excluded.start_date_utc,'
            '   playing_date = excluded.playing_date,'
            '   start_at_utc = excluded.start_at_utc,'
            '   start_time_tbd = excluded.start_time_tbd,'
            '   neutral_site = excluded.neutral_site,'
            '   conference_game = excluded.conference_game,'
            '   home_points = excluded.home_points,'
            '   away_points = excluded.away_points,'
            '   home_period_points = excluded.home_period_points,'
            '   away_period_points = excluded.away_period_points,'
            '   venue_id = excluded.venue_id, venue = excluded.venue,'
            '   city = excluded.city, state = excluded.state,'
            '   attendance = excluded.attendance,'
            '   rateable = excluded.rateable,'
            '   division_one = excluded.division_one,'
            '   exclusions = excluded.exclusions,'
            '   snapshot_id = excluded.snapshot_id',
            (entity_key('game', game['id']), game['id'], season,
             season_label(season), game['seasonType'],
             _text(game.get('tournament')), game['status'],
             game['startDate'], day.isoformat(),
             night.isoformat() if night is not None else None,
             # NULL while the tip-off time is undecided. The provider's
             # placeholder for an undecided time is midnight Eastern, a real
             # timestamp, so the flag is what tells them apart -- not the
             # timestamp looking suspicious.
             None if game.get('startTimeTbd') is True
             else (moment.isoformat().replace('+00:00', 'Z')
                   if moment is not None else None),
             1 if game.get('startTimeTbd') is True else 0,
             1 if game.get('neutralSite') is True else 0,
             None if game.get('conferenceGame') is None
             else (1 if game['conferenceGame'] else 0),
             entity_key('team', game['homeTeamId']),
             entity_key('team', game['awayTeamId']),
             home_points, away_points,
             json.dumps(game['homePeriodPoints'])
             if isinstance(game.get('homePeriodPoints'), list) else None,
             json.dumps(game['awayPeriodPoints'])
             if isinstance(game.get('awayPeriodPoints'), list) else None,
             game.get('venueId'), _text(game.get('venue')),
             _text(game.get('city')), _text(game.get('state')),
             game.get('attendance'),
             1 if verdict['rateable'] else 0,
             1 if verdict['division_one'] else 0,
             json.dumps(verdict['exclusions']), snapshot_id))
    connection.commit()
    return len(games)


def load_season(connection, season, games, division_one_teams, *,
                snapshot_id=None):
    """Store one season end to end: teams, membership, then games.

    Teams come first because a game references both sides, and opponents the
    provider does not list for the season are stored as placeholders so their
    games can be kept rather than dropped.
    """
    known = {team['id'] for team in division_one_teams}
    upsert_teams(connection, division_one_teams, snapshot_id=snapshot_id)
    upsert_team_seasons(connection, season, division_one_teams,
                        division_one=True, snapshot_id=snapshot_id)
    others = placeholder_teams(games, known)
    upsert_teams(connection, others, snapshot_id=snapshot_id)
    upsert_team_seasons(connection, season, others, division_one=False,
                        snapshot_id=snapshot_id)
    stored = upsert_games(connection, games, known, snapshot_id=snapshot_id)
    # The provider publishes ESPN's own event id for each game as `sourceId`,
    # and that id is the only join the play-by-play layer has. It is recorded
    # with the game here rather than matched later on a date and two names.
    # See src/ncaambb/espn_source.py.
    events = set_espn_event_ids(connection, espn_pairs(games))
    return dict(season=season, games=stored, division_one_teams=len(known),
                other_teams=len(others), espn_event_ids=events)


def espn_pairs(games):
    """(game id, ESPN event id) for the games the provider sends one for.

    `sourceId` arrives as a string of digits. Anything else -- absent, empty,
    or not a number -- yields no pair at all, because a game with no published
    event id must keep a NULL rather than a guess.
    """
    pairs = []
    for game in games:
        source = game.get('sourceId')
        identifier = game.get('id')
        if type(identifier) is not int:
            continue
        if isinstance(source, int) and not isinstance(source, bool):
            pairs.append((identifier, source))
        elif isinstance(source, str) and source.strip().isdigit():
            pairs.append((identifier, int(source)))
    return pairs


def _number(value):
    """A measurement, or None. A bool is not a measurement and neither is a
    missing value: coercing either one writes a number nobody recorded."""
    if value is None or isinstance(value, bool):
        return None
    return value if isinstance(value, (int, float)) else None


def _hometown(player):
    town = player.get('hometown')
    if not isinstance(town, dict):
        return (None, None, None)
    return (_text(town.get('city')), _text(town.get('state')),
            _text(town.get('country')))


def upsert_players(connection, players, *, snapshot_id=None):
    """Store player identities, keyed by the provider's athlete id.

    Two people who share a name stay two rows. A name is never an identity:
    `provider_id` is, and a row with no usable id is refused rather than
    guessed at.
    """
    keys = set()
    for player in players:
        key = entity_key('player', player['id'])
        keys.add(key)
        city, state, country = _hometown(player)
        connection.execute(
            'INSERT INTO player (player_key, provider_id, name, first_name,'
            ' last_name, date_of_birth, hometown, hometown_state,'
            ' hometown_country, snapshot_id)'
            ' VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)'
            ' ON CONFLICT(player_key) DO UPDATE SET'
            '   name = COALESCE(excluded.name, player.name),'
            '   first_name = COALESCE(excluded.first_name, player.first_name),'
            '   last_name = COALESCE(excluded.last_name, player.last_name),'
            '   date_of_birth = COALESCE(excluded.date_of_birth,'
            '                            player.date_of_birth),'
            '   hometown = COALESCE(excluded.hometown, player.hometown),'
            '   hometown_state = COALESCE(excluded.hometown_state,'
            '                             player.hometown_state),'
            '   hometown_country = COALESCE(excluded.hometown_country,'
            '                               player.hometown_country),'
            '   snapshot_id = excluded.snapshot_id',
            (key, player['id'], _text(player.get('name')),
             _text(player.get('firstName')), _text(player.get('lastName')),
             _text(player.get('dateOfBirth')), city, state, country,
             snapshot_id))
    connection.commit()
    # Distinct people, not rows seen. Rosters and box scores both carry the
    # same player, so counting rows would report twice the roll.
    return len(keys)


def season_team_ids(connection, season):
    """Provider ids that already have a team_season row for this season."""
    return {row['provider_id'] for row in connection.execute(
        'SELECT t.provider_id FROM team_season s JOIN team t USING (team_key)'
        ' WHERE s.season = ?', (season,))}


def upsert_roster_teams(connection, season, teams, *, snapshot_id=None):
    """Register teams the roster feed names and the season's team list omits.

    Only teams with no team_season row for this season are touched, because
    writing `division_one = 0` over a team the provider DOES list for the
    season would demote a real Division I team on the strength of a roster.
    """
    unseen = [team for team in teams
              if team['id'] not in season_team_ids(connection, season)]
    if not unseen:
        return 0
    upsert_teams(connection, unseen, snapshot_id=snapshot_id)
    upsert_team_seasons(connection, season, unseen, division_one=False,
                        snapshot_id=snapshot_id)
    return len(unseen)


def _known_teams(connection):
    return {row['team_key'] for row in
            connection.execute('SELECT team_key FROM team')}


def upsert_player_team_seasons(connection, season, pairs, *, snapshot_id=None):
    """Store roster membership. A transfer is two rows, never two players.

    The roster feed names teams the season's `/teams` list does not carry;
    `upsert_roster_teams` registers those first. This guard is what stops a
    team that slipped through anyway from aborting a whole season of people on
    a foreign key, and a non-zero skip count means that happened.
    Returns (stored, skipped_unknown_teams).
    """
    label = season_label(season)
    known = _known_teams(connection)
    stored, skipped = 0, 0
    for player, team_id in pairs:
        if entity_key('team', team_id) not in known:
            skipped += 1
            continue
        stored += 1
        connection.execute(
            'INSERT INTO player_team_season (player_key, team_key, season,'
            ' season_label, jersey, position, height, weight, snapshot_id)'
            ' VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)'
            ' ON CONFLICT(player_key, team_key, season) DO UPDATE SET'
            '   jersey = excluded.jersey, position = excluded.position,'
            '   height = excluded.height, weight = excluded.weight,'
            '   snapshot_id = excluded.snapshot_id',
            (entity_key('player', player['id']), entity_key('team', team_id),
             season, label, _text(player.get('jersey')),
             _text(player.get('position')), player.get('height'),
             player.get('weight'), snapshot_id))
    connection.commit()
    return stored, skipped


def _known_games(connection):
    return {row['provider_id'] for row in
            connection.execute('SELECT provider_id FROM game')}


def upsert_box_scores(connection, boxes, *, snapshot_id=None):
    """Store team and player box score lines for games already loaded.

    A line for a game this database does not hold is counted and reported, not
    dropped in silence: it means the schedule load did not cover that game.

    `team_game_stat.points` is the sum of the box score's own player points,
    which is a box-score measurement and not the authoritative final score in
    `game`. Where the two disagree the count is returned so a caller can show
    it, because that disagreement is exactly what the pilot found in the lineup
    feed and it must stay visible.
    """
    skipped, players_stored, mismatches = 0, 0, 0
    known = _known_games(connection)
    for box in boxes:
        game_id, team_id = box.get('gameId'), box.get('teamId')
        if game_id not in known:
            skipped += 1
            continue
        game_key = entity_key('game', game_id)
        team_key = entity_key('team', team_id)
        lines = box.get('players') or []
        scored = [_number(row.get('points')) for row in lines]
        measured = [value for value in scored if value is not None]
        # No player line carries a points value, so nobody measured this team's
        # score. Summing an empty list would write 0, which reads downstream as
        # a team that was held scoreless.
        points = sum(measured) if measured else None
        connection.execute(
            'INSERT INTO team_game_stat (game_key, team_key, is_home, points,'
            ' game_minutes, pace, possessions, snapshot_id)'
            ' VALUES (?, ?, ?, ?, ?, ?, ?, ?)'
            ' ON CONFLICT(game_key, team_key) DO UPDATE SET'
            '   is_home = excluded.is_home, points = excluded.points,'
            '   game_minutes = excluded.game_minutes, pace = excluded.pace,'
            '   possessions = excluded.possessions,'
            '   snapshot_id = excluded.snapshot_id',
            (game_key, team_key, 1 if box.get('isHome') is True else 0,
             points, box.get('gameMinutes'), box.get('gamePace'),
             box.get('possessions'), snapshot_id))

        stored_final = connection.execute(
            'SELECT home_team_key, home_points, away_points FROM game'
            ' WHERE game_key = ?', (game_key,)).fetchone()
        if stored_final is not None and points is not None:
            side = ('home_points' if stored_final['home_team_key'] == team_key
                    else 'away_points')
            if stored_final[side] is not None and stored_final[side] != points:
                mismatches += 1

        for row in lines:
            athlete = row.get('athleteId')
            if type(athlete) is not int:
                continue
            minutes = row.get('minutes')
            connection.execute(
                'INSERT INTO player_game_stat (game_key, player_key, team_key,'
                ' starter, minutes, points, snapshot_id)'
                ' VALUES (?, ?, ?, ?, ?, ?, ?)'
                ' ON CONFLICT(game_key, player_key) DO UPDATE SET'
                '   team_key = excluded.team_key, starter = excluded.starter,'
                '   minutes = excluded.minutes, points = excluded.points,'
                '   snapshot_id = excluded.snapshot_id',
                (game_key, entity_key('player', athlete), team_key,
                 None if row.get('starter') is None
                 else (1 if row['starter'] else 0),
                 _number(minutes), _number(row.get('points')), snapshot_id))
            players_stored += 1
    connection.commit()
    return dict(team_lines=len(boxes) - skipped, player_lines=players_stored,
                skipped_unknown_games=skipped, points_mismatches=mismatches)


def record_rating_model(connection, name, config, *, fitted_on=None,
                        held_out=None, holdout_brier=None, holdout_games=None,
                        created_at=None, snapshot_id=None):
    """Register the model a set of ratings came from, and return its id.

    The exact configuration is stored as JSON alongside what it scored on the
    season it was held out from. A rating with no model behind it is a number
    to take on trust, which is the thing this project does not do.
    """
    stamp = created_at or datetime.now(timezone.utc).isoformat()
    connection.execute(
        'INSERT INTO rating_model (name, config, fitted_on, held_out,'
        ' holdout_brier, holdout_games, created_at, snapshot_id)'
        ' VALUES (?, ?, ?, ?, ?, ?, ?, ?)'
        ' ON CONFLICT(name) DO UPDATE SET config = excluded.config,'
        '   fitted_on = excluded.fitted_on, held_out = excluded.held_out,'
        '   holdout_brier = excluded.holdout_brier,'
        '   holdout_games = excluded.holdout_games,'
        '   created_at = excluded.created_at,'
        '   snapshot_id = excluded.snapshot_id',
        (name, json.dumps(config, sort_keys=True),
         json.dumps(fitted_on) if fitted_on is not None else None,
         json.dumps(held_out) if held_out is not None else None,
         holdout_brier, holdout_games, stamp, snapshot_id))
    connection.commit()
    return connection.execute('SELECT model_id FROM rating_model WHERE name = ?',
                              (name,)).fetchone()['model_id']


def upsert_team_ratings(connection, model_id, rows, *, updated_at=None):
    """Store each team's rating at the end of each season.

    `rows` is an iterable of (team_key, season, rating, games_counted).
    """
    stamp = updated_at or datetime.now(timezone.utc).isoformat()
    stored = 0
    for team_key, season, rating, counted in rows:
        connection.execute(
            'INSERT INTO team_rating (team_key, season, model_id, rating,'
            ' games_counted, updated_at) VALUES (?, ?, ?, ?, ?, ?)'
            ' ON CONFLICT(team_key, season, model_id) DO UPDATE SET'
            '   rating = excluded.rating,'
            '   games_counted = excluded.games_counted,'
            '   updated_at = excluded.updated_at',
            (team_key, season, model_id, rating, counted, stamp))
        stored += 1
    connection.commit()
    return stored


def upsert_rating_games(connection, model_id, rows):
    """Store the per-game chain, so a rating can be audited back to its games."""
    stored = 0
    for row in rows:
        connection.execute(
            'INSERT INTO rating_game (game_key, model_id, home_pregame,'
            ' away_pregame, home_expected, home_postgame, away_postgame,'
            ' rating_change, multiplier, counted)'
            ' VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)'
            ' ON CONFLICT(game_key, model_id) DO UPDATE SET'
            '   home_pregame = excluded.home_pregame,'
            '   away_pregame = excluded.away_pregame,'
            '   home_expected = excluded.home_expected,'
            '   home_postgame = excluded.home_postgame,'
            '   away_postgame = excluded.away_postgame,'
            '   rating_change = excluded.rating_change,'
            '   multiplier = excluded.multiplier, counted = excluded.counted',
            (row['game_key'], model_id, row['home_pregame'],
             row['away_pregame'], row['home_expected'], row['home_postgame'],
             row['away_postgame'], row['rating_change'], row['multiplier'],
             row['counted']))
        stored += 1
    connection.commit()
    return stored


def set_espn_event_ids(connection, pairs):
    """Record ESPN's event id on games, from the provider's own `sourceId`.

    `pairs` is (provider game id, ESPN event id). Nothing is inferred: a game
    the provider sends no `sourceId` for keeps a NULL, because the only honest
    alternative would be matching on a date and two names.
    """
    written = 0
    for provider_id, event_id in pairs:
        if type(provider_id) is not int or type(event_id) is not int:
            raise ValueError('Both ids must be integers')
        cursor = connection.execute(
            'UPDATE game SET espn_event_id = ? WHERE provider_id = ?',
            (event_id, provider_id))
        written += cursor.rowcount
    connection.commit()
    return written


def espn_event_ids(connection, season=None):
    """{ESPN event id: game_key} for the games that carry one."""
    sql = ('SELECT game_key, espn_event_id FROM game'
           ' WHERE espn_event_id IS NOT NULL')
    params = ()
    if season is not None:
        sql += ' AND season = ?'
        params = (season,)
    return {row['espn_event_id']: row['game_key']
            for row in connection.execute(sql, params)}


def teams_by_espn_id(connection):
    """{ESPN team id: team_key}, from the logo id the provider publishes.

    This is the same key `src/institution_identity.py` joins football to
    basketball on, and the reason a play's side resolves without a name.
    """
    return {row['logo_id']: row['team_key'] for row in connection.execute(
        'SELECT team_key, logo_id FROM team WHERE logo_id IS NOT NULL')}


def upsert_plays(connection, game_key, reduced, *, snapshot_id=None,
                 team_keys=None):
    """Store one game's reduced plays. Idempotent on (game, sequence).

    A play whose side does not resolve to a team we carry keeps its ESPN id
    and a NULL `team_key`: an unresolved side has to stay visible, because
    silently dropping it would quietly delete every play of a game against an
    opponent outside Division I.
    """
    keys = team_keys if team_keys is not None else teams_by_espn_id(connection)
    names = {int(key): value for key, value in (reduced.get('type_names')
                                                or {}).items()}
    # THE GAME'S OWN ROWS ARE REPLACED, not merged into. An upsert alone
    # leaves behind any play the new response no longer has, so a corrected
    # or renumbered play-by-play would store four plays where the feed now
    # sends two -- and the file on disk and the database would disagree about
    # which is the game. Found by Codex on PR #275.
    connection.execute('DELETE FROM game_play WHERE game_key = ?', (game_key,))
    rows = 0
    for play in reduced['plays']:
        (sequence, period, clock, team_id, athletes, type_id, scoring,
         shooting, score_value, attempted, home, away, x, y) = play
        if sequence is None:
            raise ValueError(f'{game_key} has a play with no sequence number')
        connection.execute(
            'INSERT INTO game_play (game_key, sequence, period,'
            ' clock_seconds, team_key, espn_team_id, athlete_ids, type_id,'
            ' type_name, scoring, shooting, score_value, points_attempted,'
            ' home_score, away_score, shot_x, shot_y, snapshot_id)'
            ' VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)'
            ' ON CONFLICT(game_key, sequence) DO UPDATE SET'
            '   period = excluded.period,'
            '   clock_seconds = excluded.clock_seconds,'
            '   team_key = excluded.team_key,'
            '   espn_team_id = excluded.espn_team_id,'
            '   athlete_ids = excluded.athlete_ids,'
            '   type_id = excluded.type_id, type_name = excluded.type_name,'
            '   scoring = excluded.scoring, shooting = excluded.shooting,'
            '   score_value = excluded.score_value,'
            '   points_attempted = excluded.points_attempted,'
            '   home_score = excluded.home_score,'
            '   away_score = excluded.away_score,'
            '   shot_x = excluded.shot_x, shot_y = excluded.shot_y,'
            '   snapshot_id = excluded.snapshot_id',
            (game_key, sequence, period, clock,
             keys.get(team_id), team_id, json.dumps(athletes), type_id,
             names.get(type_id), scoring, shooting, score_value, attempted,
             home, away, x, y, snapshot_id))
        rows += 1
    connection.commit()
    return rows


def games_with_plays(connection, season=None):
    """The game keys that already hold plays, so a run resumes."""
    sql = 'SELECT DISTINCT game_key FROM game_play'
    params = ()
    if season is not None:
        sql = ('SELECT DISTINCT p.game_key FROM game_play p'
               ' JOIN game g ON g.game_key = p.game_key WHERE g.season = ?')
        params = (season,)
    return {row[0] for row in connection.execute(sql, params)}
