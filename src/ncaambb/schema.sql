-- NCAA men's basketball schema. Independent of db/league.db in every respect:
-- its own file, its own tables, its own identity scheme. No football table is
-- referenced and no football id is joinable to anything here.
--
-- Provider Elo is deliberately absent. /games returns homeTeamEloStart and
-- homeTeamEloEnd; storing them would let a provider rating leak into ours.

CREATE TABLE IF NOT EXISTS schema_version (
    version INTEGER NOT NULL
);

-- One row per ingestion run, so every stored row can be traced to the request
-- that produced it and the revision of the code that ran.
CREATE TABLE IF NOT EXISTS snapshot (
    snapshot_id     INTEGER PRIMARY KEY AUTOINCREMENT,
    kind            TEXT    NOT NULL,
    season          INTEGER,
    retrieved_at    TEXT    NOT NULL,
    -- When the PROVIDER answered, as against when this row was written.
    -- A reload from the raw cache writes a row now over data fetched days
    -- ago, and retrieved_at alone cannot tell the two apart, so an export
    -- built from cache looked exactly as fresh as one built from a fetch.
    -- NULL means the cache carries no record of its own age, which is true
    -- of every file cached before this column existed.
    data_fetched_at TEXT,
    source_revision TEXT,
    requests        INTEGER NOT NULL DEFAULT 0,
    retries         INTEGER NOT NULL DEFAULT 0,
    rows_seen       INTEGER NOT NULL DEFAULT 0,
    notes           TEXT
);

CREATE TABLE IF NOT EXISTS team (
    team_key        TEXT    PRIMARY KEY,
    provider_id     INTEGER NOT NULL UNIQUE,
    school          TEXT    NOT NULL,
    mascot          TEXT,
    abbreviation    TEXT,
    display_name    TEXT,
    short_name      TEXT,
    primary_color   TEXT,
    secondary_color TEXT,
    current_venue   TEXT,
    current_city    TEXT,
    current_state   TEXT,
    -- The id the provider's own logo CDN files a school's mark under, read
    -- out of the `logos` URLs it sends with every team. It is the school's
    -- ESPN id, which is NOT this provider's team id -- Siena is team 264 and
    -- mark 2561 -- so it is stored rather than derived. NULL for a school
    -- the feed sends no mark for, and for every placeholder opponent.
    logo_id         INTEGER,
    first_seen_snapshot INTEGER REFERENCES snapshot(snapshot_id),
    last_seen_snapshot  INTEGER REFERENCES snapshot(snapshot_id)
);

-- Membership is per season because it moves every year: the Division I count
-- measured 362, 364, 365 and 365 across 2024-2027.
CREATE TABLE IF NOT EXISTS team_season (
    team_key      TEXT    NOT NULL REFERENCES team(team_key),
    season        INTEGER NOT NULL,
    season_label  TEXT    NOT NULL,
    conference_id INTEGER,
    conference    TEXT,
    division_one  INTEGER NOT NULL,
    snapshot_id   INTEGER REFERENCES snapshot(snapshot_id),
    PRIMARY KEY (team_key, season)
);

CREATE TABLE IF NOT EXISTS game (
    game_key       TEXT    PRIMARY KEY,
    provider_id    INTEGER NOT NULL UNIQUE,
    season         INTEGER NOT NULL,
    season_label   TEXT    NOT NULL,
    season_type    TEXT    NOT NULL,
    tournament     TEXT,
    status         TEXT    NOT NULL,
    start_date     TEXT    NOT NULL,
    start_date_utc TEXT    NOT NULL,
    -- The calendar date this game is played on in the Eastern United States,
    -- which is the day a scoreboard files it under. It is NOT the UTC date:
    -- 36% of the 2026-27 schedule falls on a different UTC date than the night
    -- it is played, because a 7pm Eastern tip-off is already tomorrow in UTC.
    playing_date   TEXT,
    -- The instant the game starts, in UTC, when the provider has decided one.
    -- NULL while the tip-off time is undecided, so that a page can show the
    -- time it knows and say "time to be decided" for the rest, rather than
    -- showing every game as midnight.
    start_at_utc   TEXT,
    -- 44% of the 2026-27 schedule has no tip-off time yet. A missing time is
    -- recorded as such; it is never rendered or stored as midnight.
    start_time_tbd INTEGER NOT NULL DEFAULT 0,
    neutral_site   INTEGER NOT NULL DEFAULT 0,
    conference_game INTEGER,
    home_team_key  TEXT    NOT NULL REFERENCES team(team_key),
    away_team_key  TEXT    NOT NULL REFERENCES team(team_key),
    -- NULL means the provider gave no score. Never 0.
    home_points    INTEGER,
    away_points    INTEGER,
    home_period_points TEXT,
    away_period_points TEXT,
    venue_id       INTEGER,
    venue          TEXT,
    city           TEXT,
    state          TEXT,
    attendance     INTEGER,
    espn_event_id  INTEGER,
    -- Whether this game may update a Division I rating, and if not, why.
    rateable       INTEGER NOT NULL,
    division_one   INTEGER NOT NULL,
    exclusions     TEXT    NOT NULL,
    snapshot_id    INTEGER REFERENCES snapshot(snapshot_id)
);

-- ESPN's own event id for this game, which the provider itself publishes as
-- `sourceId` on every row. It is NOT this provider's game id -- game 209753
-- is event 401817527 -- so it is stored rather than derived, and it is what
-- the play-by-play layer joins on. NULL for a game the feed sends none for.
-- See src/ncaambb/espn_source.py.

CREATE INDEX IF NOT EXISTS game_by_season ON game(season, start_date_utc);
CREATE INDEX IF NOT EXISTS game_by_home ON game(home_team_key, season);
CREATE INDEX IF NOT EXISTS game_by_away ON game(away_team_key, season);
CREATE INDEX IF NOT EXISTS game_rateable ON game(season, rateable);

-- One identity per person, for their whole career.
CREATE TABLE IF NOT EXISTS player (
    player_key    TEXT    PRIMARY KEY,
    provider_id   INTEGER NOT NULL UNIQUE,
    name          TEXT,
    first_name    TEXT,
    last_name     TEXT,
    date_of_birth TEXT,
    hometown      TEXT,
    hometown_state TEXT,
    hometown_country TEXT,
    snapshot_id   INTEGER REFERENCES snapshot(snapshot_id)
);

-- A transfer is two rows here, never two players. Players are never equated by
-- name: the provider id is the identity and this table is the membership.
CREATE TABLE IF NOT EXISTS player_team_season (
    player_key   TEXT    NOT NULL REFERENCES player(player_key),
    team_key     TEXT    NOT NULL REFERENCES team(team_key),
    season       INTEGER NOT NULL,
    season_label TEXT    NOT NULL,
    jersey       TEXT,
    position     TEXT,
    height       REAL,
    weight       REAL,
    snapshot_id  INTEGER REFERENCES snapshot(snapshot_id),
    PRIMARY KEY (player_key, team_key, season)
);

CREATE INDEX IF NOT EXISTS roster_by_team_season
    ON player_team_season(team_key, season);

CREATE TABLE IF NOT EXISTS team_game_stat (
    game_key    TEXT    NOT NULL REFERENCES game(game_key),
    team_key    TEXT    NOT NULL REFERENCES team(team_key),
    is_home     INTEGER NOT NULL,
    points      INTEGER,
    game_minutes REAL,
    pace        REAL,
    possessions REAL,
    snapshot_id INTEGER REFERENCES snapshot(snapshot_id),
    PRIMARY KEY (game_key, team_key)
);

CREATE TABLE IF NOT EXISTS player_game_stat (
    game_key    TEXT    NOT NULL REFERENCES game(game_key),
    player_key  TEXT    NOT NULL REFERENCES player(player_key),
    team_key    TEXT    NOT NULL REFERENCES team(team_key),
    starter     INTEGER,
    -- NULL minutes means the provider recorded none, not zero played.
    minutes     REAL,
    points      REAL,
    snapshot_id INTEGER REFERENCES snapshot(snapshot_id),
    PRIMARY KEY (game_key, player_key)
);

CREATE INDEX IF NOT EXISTS player_game_by_player
    ON player_game_stat(player_key);

-- OUR ratings, and only ours. The provider's per-game Elo is still absent
-- from `game`, `team` and `team_season`, and a test asserts that; these tables
-- hold what src/ncaambb/elo.py computed, stamped with the exact configuration
-- it ran with, so a rating can never be read without knowing which model made
-- it or what that model scored on a season it had not seen.
CREATE TABLE IF NOT EXISTS rating_model (
    model_id        INTEGER PRIMARY KEY AUTOINCREMENT,
    name            TEXT    NOT NULL UNIQUE,
    config          TEXT    NOT NULL,
    fitted_on       TEXT,
    held_out        TEXT,
    holdout_brier   REAL,
    holdout_games   INTEGER,
    created_at      TEXT    NOT NULL,
    snapshot_id     INTEGER REFERENCES snapshot(snapshot_id)
);

-- A team's rating at the END of a season. Keyed by model as well as season, so
-- two models can be stored side by side and never averaged together.
CREATE TABLE IF NOT EXISTS team_rating (
    team_key      TEXT    NOT NULL REFERENCES team(team_key),
    season        INTEGER NOT NULL,
    model_id      INTEGER NOT NULL REFERENCES rating_model(model_id),
    rating        REAL    NOT NULL,
    games_counted INTEGER NOT NULL,
    updated_at    TEXT    NOT NULL,
    PRIMARY KEY (team_key, season, model_id)
);

CREATE INDEX IF NOT EXISTS rating_by_season
    ON team_rating(season, model_id);

-- The per-game chain. Each game's postgame rating is the next game's pregame
-- rating for that team, which is what makes a replay auditable rather than a
-- number to take on trust. `counted = 0` is a game the model declined to learn
-- from (unplayed, cancelled or level) and its change is 0, never a half-win.
CREATE TABLE IF NOT EXISTS rating_game (
    game_key      TEXT    NOT NULL REFERENCES game(game_key),
    model_id      INTEGER NOT NULL REFERENCES rating_model(model_id),
    home_pregame  REAL    NOT NULL,
    away_pregame  REAL    NOT NULL,
    home_expected REAL    NOT NULL,
    home_postgame REAL    NOT NULL,
    away_postgame REAL    NOT NULL,
    rating_change REAL    NOT NULL,
    multiplier    REAL,
    counted       INTEGER NOT NULL,
    PRIMARY KEY (game_key, model_id)
);

-- One row per play, reduced from ESPN's public summary feed. The basketball
-- archive had no play table at all before this: the provider this database is
-- otherwise built from publishes none.
--
-- ESPN's prose description of a play is deliberately NOT stored. It is their
-- editorial copy, it is the bulkiest field in the feed, and nothing computed
-- here reads it; what a play WAS is `type_id` with its name, and who did it is
-- `athlete_ids`.
CREATE TABLE IF NOT EXISTS game_play (
    game_key        TEXT    NOT NULL REFERENCES game(game_key),
    -- The feed's own ordering within the game. Unique with the game, which is
    -- what makes a re-collection idempotent instead of duplicating a game.
    sequence        INTEGER NOT NULL,
    period          INTEGER,
    -- Seconds remaining in the period. NULL when the feed sent no usable
    -- clock, never 0: a missing clock read as zero puts a play at the end of
    -- a period it happened in the middle of.
    clock_seconds   INTEGER,
    -- Our team, where the side resolves to one. NULL for a side this database
    -- does not carry, which is most non-Division-I opponents; the ESPN id is
    -- kept beside it either way, so an unresolved side is visible rather than
    -- lost.
    team_key        TEXT    REFERENCES team(team_key),
    espn_team_id    INTEGER,
    -- A JSON array of ESPN athlete ids, in the order the feed named them.
    -- Empty for a play that names nobody, e.g. the end of a period.
    athlete_ids     TEXT    NOT NULL,
    type_id         INTEGER,
    type_name       TEXT,
    scoring         INTEGER NOT NULL DEFAULT 0,
    shooting        INTEGER NOT NULL DEFAULT 0,
    score_value     INTEGER,
    points_attempted INTEGER,
    home_score      INTEGER,
    away_score      INTEGER,
    -- The shot location the feed carries. NULL together when it carries none.
    shot_x          INTEGER,
    shot_y          INTEGER,
    snapshot_id     INTEGER REFERENCES snapshot(snapshot_id),
    PRIMARY KEY (game_key, sequence)
);

CREATE INDEX IF NOT EXISTS play_by_team ON game_play(team_key);
CREATE INDEX IF NOT EXISTS play_shots ON game_play(game_key, shooting);
