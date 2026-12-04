"""What the historical NBA dataset ACTUALLY contains, table by table.

An audit, not an ingest. Nothing here opens our own database, writes under
`db/` or `ui/`, or decides anything about a rating. Every SQLite file is
opened READ-ONLY (`mode=ro`), so the audit cannot alter the thing it is
measuring even by accident.

The whole design rests on one rule: DISCOVER, DO NOT ASSUME. The tables are
not named in advance; they are found and then scored against column-name
signatures, and the report says which table was taken for which role and on
what evidence. A role nothing fits is reported as absent, and every
coverage figure for it is NULL -- not zero. The distinction matters because
a statistic nobody recorded in 1952 and a statistic recorded as zero are
different facts, and the second one would quietly libel the era.

Two traps this is built to avoid:

1. **Player-game coverage is never inferred from team-game coverage.** A
   season can have every game and no box scores. The matrix counts the
   player rows themselves, and counts the GAMES those rows cover.
2. **A season label is a convention, not a number.** `22003` is the
   2003-04 regular season, `2003` might be either half of it, and
   `"2003-04"` is a third spelling. `normalize_season` handles all three
   and the report states which convention was detected and shows raw
   examples, so the mapping can be checked rather than believed.
"""

from __future__ import annotations

import csv
import json
import re
import sqlite3
import sys
from datetime import datetime, timezone
from pathlib import Path

from src.nba.historical_source import file_kind

# ---------------------------------------------------------------- vocabulary
#
# Column-name synonyms, lowercased. A dataset is free to spell these however
# it likes; what it cannot do is hide them, so a name-based match is the
# honest first pass and the role report carries the evidence for review.

PLAYER_REF = ('player_id', 'playerid', 'person_id', 'personid', 'athlete_id',
              'player_key', 'nba_id')
GAME_REF = ('game_id', 'gameid', 'game_key')
TEAM_REF = ('team_id', 'teamid', 'team_id_home', 'team_id_away', 'team_abbrev',
            'team_abbreviation', 'team_key')
SEASON_REF = ('season', 'season_id', 'seasonid', 'season_year', 'year',
              'yearid', 'season_end_year')
DATE_REF = ('game_date', 'gamedate', 'game_date_est', 'date', 'game_datetime')
TYPE_REF = ('season_type', 'seasontype', 'game_type', 'type')
NAME_REF = ('player_name', 'full_name', 'display_first_last', 'name',
            'first_name', 'display_name')

# The statistics the coverage matrix reports on, each with the column names
# that could carry it. `minutes` first because it is what decides whether a
# man played at all in this archive's football and basketball layers alike.
STAT_COLUMNS = {
    'minutes': ('min', 'minutes', 'min_played', 'mp', 'minutes_played'),
    'points': ('pts', 'points'),
    'rebounds': ('reb', 'rebounds', 'treb', 'trb', 'total_rebounds'),
    'assists': ('ast', 'assists'),
    'steals': ('stl', 'steals'),
    'blocks': ('blk', 'blocks', 'blocked_shots'),
    'turnovers': ('tov', 'turnovers', 'to'),
    'shooting': ('fga', 'fg_attempted', 'field_goals_attempted', 'fga2'),
    'free_throws': ('fta', 'ft_attempted', 'free_throws_attempted'),
    'three_point': ('fg3a', 'fg3_attempted', 'three_point_attempted', 'tpa'),
    'plus_minus': ('plus_minus', 'plusminus', 'plus_minus_home'),
}

# What a table must have to be taken for a role, and the markers that raise
# its score. `forbid` is how a season rollup is told from a box score: both
# carry a player and points; only one carries a game.
ROLE_SIGNATURES = {
    'team_game': {
        'must': (GAME_REF, TEAM_REF),
        'markers': ('pts_home', 'pts_away', 'pts', 'game_date', 'season_id',
                    'season', 'wl_home', 'matchup_home', 'team_id_home',
                    'team_id_away', 'season_type'),
        'forbid': (),
        'what': 'team-level game results',
    },
    'player_game': {
        'must': (PLAYER_REF, GAME_REF),
        # A STATISTIC, not merely the two ids. The first real run took the
        # dataset's `inactive_players` -- a player id, a game id and nothing
        # else -- for the box scores, and reported 109,051 "player-game
        # rows" against 64,034 games, which is 1.7 men a game. Two ids make
        # a table ABOUT a player in a game; they do not make a box score.
        'needs_one_of': (('min', 'minutes', 'mp'), ('pts', 'points'),
                         ('fga', 'fgm', 'reb', 'ast')),
        'markers': ('min', 'pts', 'reb', 'ast', 'stl', 'blk', 'tov', 'fga',
                    'fgm', 'start_position', 'comment', 'plus_minus'),
        'forbid': (),
        'what': 'player-game box scores',
    },
    'player_season': {
        'must': (PLAYER_REF, SEASON_REF),
        'needs_one_of': (('pts', 'points'), ('gp', 'games_played'),
                         ('min', 'minutes'), ('reb', 'ast', 'fga')),
        'markers': ('gp', 'games_played', 'pts', 'reb', 'ast', 'min',
                    'team_id', 'fga'),
        'forbid': GAME_REF,
        'what': 'player-season statistics',
    },
    'person': {
        'must': (PLAYER_REF, NAME_REF),
        'markers': ('birthdate', 'birth_date', 'height', 'weight', 'position',
                    'from_year', 'to_year', 'school', 'country', 'draft_year',
                    'is_active'),
        'forbid': GAME_REF + ('pts',),
        'what': 'player identities',
    },
    'team': {
        'must': (TEAM_REF, ('full_name', 'nickname', 'city', 'team_name',
                            'abbreviation')),
        'markers': ('city', 'state', 'year_founded', 'arena', 'abbreviation',
                    'nickname'),
        'forbid': PLAYER_REF + GAME_REF,
        'what': 'franchise identities',
    },
    'play_by_play': {
        'must': (GAME_REF, ('eventnum', 'event_num', 'eventmsgtype',
                            'period', 'play_id')),
        'markers': ('homedescription', 'visitordescription', 'pctimestring',
                    'score', 'eventmsgtype', 'player1_id', 'period'),
        'forbid': (),
        'what': 'play-by-play events',
    },
    'team_season': {
        'must': (TEAM_REF, SEASON_REF),
        'markers': ('wins', 'losses', 'w', 'l', 'conf_rank', 'div_rank',
                    'pts', 'team_name'),
        'forbid': PLAYER_REF + GAME_REF,
        'what': 'team-season statistics',
    },
}

POSTSEASON_WORDS = ('playoff', 'post', 'final', 'play-in', 'playin',
                    'play in')
PRESEASON_WORDS = ('pre season', 'preseason', 'pre-season', 'exhibition')
ALLSTAR_WORDS = ('all star', 'all-star', 'allstar')
# NBA season_id prefixes, as the league's own ids use them.
SEASON_ID_PREFIX = {'1': 'preseason', '2': 'regular', '3': 'all-star',
                    '4': 'postseason', '5': 'play-in'}

# The thresholds that turn measurements into tiers, one set per use case.
# Written down in one place because a tier is a judgement and a judgement
# that lives inside an `if` is a judgement nobody can review.
TIER_RULES = {
    'team_elo': {
        'needs': 'team game results with scores and dates',
        'metrics': ('scores_coverage', 'dates_coverage'),
        'a': 0.99, 'b': 0.90,
    },
    'player_profiles': {
        'needs': 'box scores covering the games of the season',
        'metrics': ('player_game_coverage', 'points_coverage'),
        'a': 0.95, 'b': 0.70,
    },
    'leaderboards': {
        'needs': 'box scores with minutes, rebounds and assists',
        'metrics': ('player_game_coverage', 'minutes_coverage',
                    'rebounds_coverage', 'assists_coverage'),
        'a': 0.95, 'b': 0.70,
    },
    'player_impact': {
        'needs': 'possession-level or plus/minus evidence',
        'metrics': ('possessions_coverage', 'plus_minus_coverage'),
        'a': 0.90, 'b': 0.50, 'best_of': True,
    },
}

COVERAGE_COLUMNS = (
    'season', 'season_label', 'league', 'teams', 'players', 'team_games',
    'regular_season_games', 'preseason_or_allstar_games',
    'player_games', 'games_with_player_rows', 'player_game_coverage',
    'player_season_records', 'playoff_games', 'player_playoff_games',
    'scores_coverage', 'dates_coverage', 'minutes_coverage',
    'points_coverage', 'rebounds_coverage', 'assists_coverage',
    'steals_coverage', 'blocks_coverage', 'turnovers_coverage',
    'shooting_coverage', 'three_point_coverage', 'plus_minus_coverage',
    'possessions_coverage', 'impact_coverage',
    'tier_team_elo', 'tier_player_profiles', 'tier_leaderboards',
    'tier_player_impact', 'coverage_tier',
)


# ------------------------------------------------------------------ helpers

def connect_readonly(path: Path) -> sqlite3.Connection:
    """Open a dataset database so that it cannot be written.

    `mode=ro` is the point of this function. An audit that could modify the
    file it audits is not an audit.
    """
    uri = f'file:{Path(path).resolve().as_posix()}?mode=ro'
    connection = sqlite3.connect(uri, uri=True)
    connection.row_factory = sqlite3.Row
    return connection


def quote(identifier: str) -> str:
    return '"' + identifier.replace('"', '""') + '"'


def first_match(columns, candidates) -> str | None:
    """The first of `candidates` present in `columns`, matched case-blind."""
    lowered = {name.lower(): name for name in columns}
    for candidate in candidates:
        if candidate in lowered:
            return lowered[candidate]
    return None


def all_matches(columns, candidates) -> list[str]:
    lowered = {name.lower(): name for name in columns}
    return [lowered[c] for c in candidates if c in lowered]


def normalize_season(value) -> tuple[int | None, str, str | None]:
    """A season label as an ending year, plus the convention it came in.

    Returns `(ending_year, convention, season_type_hint)`. The hint is only
    set where the label itself carries the phase, as the league's own
    `season_id` does.
    """
    if value is None:
        return None, 'missing', None
    text = str(value).strip()
    if not text:
        return None, 'missing', None

    # 2003-04, 2003/04, 2003-2004
    span = re.fullmatch(r'(\d{4})\s*[-/]\s*(\d{2}|\d{4})', text)
    if span:
        start = int(span.group(1))
        tail = span.group(2)
        end = int(tail) if len(tail) == 4 else start // 100 * 100 + int(tail)
        if end < start:            # 1999-00
            end += 100
        return end, 'span', None

    if re.fullmatch(r'\d{5}', text) and text[0] in SEASON_ID_PREFIX:
        start = int(text[1:])
        if 1900 <= start <= 2100:
            return start + 1, 'league season_id', SEASON_ID_PREFIX[text[0]]

    if re.fullmatch(r'\d{4}', text):
        year = int(text)
        if 1900 <= year <= 2100:
            # A bare year is the year the season STARTED in every NBA feed
            # this project has met, so it is reported as the ending year to
            # match our own archive's convention, and the convention is
            # named in the report so the choice can be overruled.
            return year + 1, 'start year', None

    if re.fullmatch(r'\d{6,8}', text):      # a date masquerading as a season
        return None, 'looks like a date', None
    return None, f'unrecognised ({text[:12]})', None


def classify_season_type(value, hint: str | None = None) -> str:
    """Regular season, postseason, pre-season or all-star."""
    if value is not None:
        text = str(value).strip().lower()
        if text:
            if any(word in text for word in PRESEASON_WORDS):
                return 'preseason'
            if any(word in text for word in ALLSTAR_WORDS):
                return 'all-star'
            if any(word in text for word in POSTSEASON_WORDS):
                return 'postseason'
            if 'regular' in text or text in {'2', 'rs'}:
                return 'regular'
    return hint or 'unknown'


def ratio(numerator, denominator) -> float | None:
    """A fraction, or NULL when there is nothing to divide by.

    Zero over zero is not zero here. A season with no box scores has no
    minutes coverage; reporting 0.0 would read as "minutes were recorded as
    nothing", which is a different and false claim.
    """
    if not denominator:
        return None
    return round(numerator / denominator, 4)


def tier_for(row: dict, use_case: str) -> str:
    rule = TIER_RULES[use_case]
    values = [row.get(metric) for metric in rule['metrics']]
    present = [v for v in values if v is not None]
    if not present:
        return 'unavailable'
    # Most use cases need every metric; impact needs only the best evidence
    # it can get, because possessions and plus/minus are alternatives.
    score = max(present) if rule.get('best_of') else min(present)
    if score <= 0:
        return 'unavailable'
    if score >= rule['a'] and len(present) == len(values):
        return 'A'
    if score >= rule['b']:
        return 'B'
    return 'C'


# ------------------------------------------------------------ schema audit

def table_names(connection) -> list[str]:
    rows = connection.execute(
        "SELECT name FROM sqlite_master WHERE type = 'table'"
        " AND name NOT LIKE 'sqlite_%' ORDER BY name").fetchall()
    return [row['name'] for row in rows]


def column_info(connection, table: str) -> list[dict]:
    rows = connection.execute(f'PRAGMA table_info({quote(table)})').fetchall()
    return [{'name': row['name'], 'declared_type': row['type'] or None,
             'not_null': bool(row['notnull']),
             'primary_key': bool(row['pk'])} for row in rows]


def declared_foreign_keys(connection, table: str) -> list[dict]:
    rows = connection.execute(
        f'PRAGMA foreign_key_list({quote(table)})').fetchall()
    return [{'column': row['from'], 'references': f"{row['table']}."
             f"{row['to']}"} for row in rows]


def id_like(name: str) -> bool:
    lowered = name.lower()
    return (lowered.endswith('_id') or lowered in {'id', 'gameid', 'playerid',
                                                   'teamid'}
            or lowered.endswith('id') or lowered.endswith('_key')
            or lowered.endswith('_no') or lowered.endswith('num'))


def audit_table(connection, table: str, *,
                distinct_cap: int = 5_000_000) -> dict:
    """One table: shape, null rates, key candidates, date and season span."""
    columns = column_info(connection, table)
    names = [column['name'] for column in columns]
    rows = connection.execute(
        f'SELECT COUNT(*) AS n FROM {quote(table)}').fetchone()['n']

    audit = {
        'table': table,
        'rows': rows,
        'columns': columns,
        'column_names': names,
        'declared_primary_key': [c['name'] for c in columns
                                 if c['primary_key']],
        'declared_foreign_keys': declared_foreign_keys(connection, table),
        'null_rate_by_column': {},
        'inferred_types': {},
        'primary_key_candidates': [],
        'date_range': None,
        'season_range': None,
        'season_convention': None,
        'season_examples': [],
        'duplicates': None,
        'duplicate_basis': None,
    }
    if not names:
        return audit

    if rows:
        selects = ', '.join(
            f'SUM(CASE WHEN {quote(n)} IS NULL THEN 1 ELSE 0 END)'
            for n in names)
        counted = connection.execute(
            f'SELECT {selects} FROM {quote(table)}').fetchone()
        audit['null_rate_by_column'] = {
            name: round((counted[index] or 0) / rows, 4)
            for index, name in enumerate(names)}
        # The declared type is often empty in a dataset exported from a
        # dataframe, so the type actually stored is worth recording.
        for name in names:
            found = connection.execute(
                f'SELECT DISTINCT typeof({quote(name)}) AS t '
                f'FROM {quote(table)} WHERE {quote(name)} IS NOT NULL '
                'LIMIT 4').fetchall()
            audit['inferred_types'][name] = sorted(r['t'] for r in found)
    else:
        audit['null_rate_by_column'] = {name: None for name in names}

    # Key candidates: only id-ish columns are tested, because COUNT(DISTINCT)
    # over every column of a multi-million-row table costs more than the
    # answer is worth.
    if rows and rows <= distinct_cap:
        for name in names:
            if not id_like(name):
                continue
            if audit['null_rate_by_column'].get(name):
                continue
            distinct = connection.execute(
                f'SELECT COUNT(DISTINCT {quote(name)}) AS n '
                f'FROM {quote(table)}').fetchone()['n']
            if distinct == rows:
                audit['primary_key_candidates'].append(name)

    date_column = first_match(names, DATE_REF)
    if date_column and rows:
        span = connection.execute(
            f'SELECT MIN({quote(date_column)}) AS lo, '
            f'MAX({quote(date_column)}) AS hi FROM {quote(table)} '
            f'WHERE {quote(date_column)} IS NOT NULL').fetchone()
        audit['date_range'] = {'column': date_column,
                               'earliest': span['lo'], 'latest': span['hi']}

    season_column = first_match(names, SEASON_REF)
    if season_column and rows:
        raw = [r['v'] for r in connection.execute(
            f'SELECT DISTINCT {quote(season_column)} AS v FROM {quote(table)} '
            f'WHERE {quote(season_column)} IS NOT NULL '
            'ORDER BY 1 LIMIT 4000').fetchall()]
        mapped = [normalize_season(value) for value in raw]
        years = sorted({year for year, _, _ in mapped if year})
        conventions = sorted({convention for _, convention, _ in mapped})
        audit['season_range'] = (
            {'column': season_column, 'earliest': years[0],
             'latest': years[-1], 'distinct': len(years)} if years else
            {'column': season_column, 'earliest': None, 'latest': None,
             'distinct': 0})
        audit['season_convention'] = conventions
        audit['season_examples'] = [str(value) for value in raw[:6]]

    return audit


def count_duplicates(connection, table: str, audit: dict,
                     key: list[str] | None) -> None:
    """How many rows repeat a key, and which key that was."""
    rows = audit['rows']
    if not rows:
        audit['duplicates'], audit['duplicate_basis'] = 0, 'empty table'
        return
    if not key:
        if rows > 2_000_000:
            audit['duplicate_basis'] = (
                'not tested: no key candidate and the table is too large to '
                'compare whole rows')
            return
        key = audit['column_names']
        basis = 'whole row'
    else:
        basis = ' + '.join(key)
    columns = ', '.join(quote(name) for name in key)
    distinct = connection.execute(
        f'SELECT COUNT(*) AS n FROM (SELECT {columns} FROM {quote(table)} '
        f'GROUP BY {columns})').fetchone()['n']
    audit['duplicates'] = rows - distinct
    audit['duplicate_basis'] = basis


def score_role(audit: dict, role: str) -> dict | None:
    """How well a table fits a role, and on what evidence.

    A table whose identifiers fit but whose EVIDENCE does not comes back
    with `fits: False` rather than as nothing, so the report can say "this
    looked like the box scores and is not" instead of leaving a reader to
    wonder which table was considered.
    """
    signature = ROLE_SIGNATURES[role]
    names = audit['column_names']
    if not names:
        return None
    matched_must = []
    for group in signature['must']:
        found = first_match(names, group)
        if not found:
            return None
        matched_must.append(found)
    if signature['forbid'] and first_match(names, signature['forbid']):
        return None
    # ANY one of these groups is enough -- the name says one of, and
    # requiring one from each would refuse a season rollup that carries
    # points and games but no minutes.
    evidence = signature.get('needs_one_of', ())
    satisfied = [group for group in evidence if first_match(names, group)]
    missing = [] if (not evidence or satisfied) else [
        '/'.join(group) for group in evidence]
    markers = all_matches(names, signature['markers'])
    return {
        'table': audit['table'],
        'rows': audit['rows'],
        'score': len(markers) + len(matched_must),
        'matched_required': matched_must,
        'matched_markers': markers,
        'fits': not missing,
        'missing_evidence': missing,
    }


def classify_tables(audits: list[dict]) -> dict:
    """Which table fills which role. Ties break on row count, then name."""
    roles = {}
    for role in ROLE_SIGNATURES:
        scored = [c for c in (score_role(a, role) for a in audits) if c]
        candidates = [c for c in scored if c['fits']]
        near = [{'table': c['table'], 'rows': c['rows'],
                 'missing_evidence': c['missing_evidence']}
                for c in scored if not c['fits']]
        if not candidates:
            roles[role] = {'table': None,
                           'what': ROLE_SIGNATURES[role]['what'],
                           'candidates': [], 'near_misses': near}
            continue
        candidates.sort(key=lambda c: (-c['score'], -c['rows'], c['table']))
        chosen = candidates[0]
        roles[role] = {
            'table': chosen['table'],
            'what': ROLE_SIGNATURES[role]['what'],
            'rows': chosen['rows'],
            'matched_required': chosen['matched_required'],
            'matched_markers': chosen['matched_markers'],
            'candidates': [{'table': c['table'], 'score': c['score'],
                            'rows': c['rows']} for c in candidates[:6]],
            'near_misses': near,
        }
    return roles


# --------------------------------------------------------- coverage matrix

def _season_of_row(season_value, type_value) -> tuple[int | None, str]:
    year, _, hint = normalize_season(season_value)
    return year, classify_season_type(type_value, hint)


def games_by_season(connection, audits: dict, roles: dict) -> dict:
    """Team-game counts, score and date completeness, per season."""
    role = roles.get('team_game') or {}
    table = role.get('table')
    if not table:
        return {}, {}
    names = audits[table]['column_names']
    season = first_match(names, SEASON_REF)
    if not season:
        return {}, {}
    kind = first_match(names, TYPE_REF)
    date = first_match(names, DATE_REF)
    home = first_match(names, ('team_id_home', 'home_team_id', 'team_id'))
    away = first_match(names, ('team_id_away', 'away_team_id', 'opponent_id'))
    score_columns = all_matches(
        names, ('pts_home', 'pts_away', 'pts', 'points', 'home_score',
                'away_score'))

    unmapped: dict[str, int] = {}
    pieces = [f'{quote(season)} AS season_raw',
              (f'{quote(kind)}' if kind else 'NULL') + ' AS type_raw',
              'COUNT(*) AS games']
    if score_columns:
        condition = ' AND '.join(f'{quote(c)} IS NOT NULL'
                                 for c in score_columns)
        pieces.append(f'SUM(CASE WHEN {condition} THEN 1 ELSE 0 END) '
                      'AS with_scores')
    if date:
        pieces.append(f'SUM(CASE WHEN {quote(date)} IS NOT NULL THEN 1 '
                      'ELSE 0 END) AS with_dates')
    if home:
        pieces.append(f'COUNT(DISTINCT {quote(home)}) AS home_teams')
    if away:
        pieces.append(f'COUNT(DISTINCT {quote(away)}) AS away_teams')

    sql = (f"SELECT {', '.join(pieces)} FROM {quote(table)} "
           'GROUP BY season_raw, type_raw')
    seasons: dict[int, dict] = {}
    for row in connection.execute(sql):
        year, phase = _season_of_row(row['season_raw'], row['type_raw'])
        if year is None:
            # NOT a silent `continue`. A row whose season label cannot be
            # read is a hole in the matrix, and a hole nobody counted reads
            # as a season that was never played.
            label = str(row['season_raw'])[:16]
            unmapped[label] = unmapped.get(label, 0) + row['games']
            continue
        bucket = seasons.setdefault(year, {
            'team_games': 0, 'with_scores': 0, 'with_dates': 0,
            'playoff_games': 0, 'teams': 0, 'preseason_games': 0,
            'regular_games': 0})
        if phase in ('preseason', 'all-star'):
            bucket['preseason_games'] += row['games']
            continue
        bucket['team_games'] += row['games']
        if phase == 'regular':
            bucket['regular_games'] += row['games']
        if 'with_scores' in row.keys():
            bucket['with_scores'] += row['with_scores'] or 0
        if 'with_dates' in row.keys():
            bucket['with_dates'] += row['with_dates'] or 0
        if phase == 'postseason' or phase == 'play-in':
            bucket['playoff_games'] += row['games']
        for key in ('home_teams', 'away_teams'):
            if key in row.keys():
                bucket['teams'] = max(bucket['teams'], row[key] or 0)
    return seasons, unmapped


def _season_join(audits: dict, table: str, roles: dict):
    """How to get a season for a table that may not carry one.

    Returns `(from_clause, season_expression, type_expression, note)`. A box
    score table with no season column is joined to the game table rather
    than left out, and the note records that it was joined.
    """
    names = audits[table]['column_names']
    season = first_match(names, SEASON_REF)
    kind = first_match(names, TYPE_REF)
    if season:
        return (quote(table), f'{quote(table)}.{quote(season)}',
                f'{quote(table)}.{quote(kind)}' if kind else 'NULL',
                f'{table} carries its own season column ({season})')

    game_role = roles.get('team_game') or {}
    game_table = game_role.get('table')
    if not game_table:
        return None, None, None, f'{table} has no season and no game table'
    game_names = audits[game_table]['column_names']
    game_season = first_match(game_names, SEASON_REF)
    left = first_match(names, GAME_REF)
    right = first_match(game_names, GAME_REF)
    if not (game_season and left and right):
        return None, None, None, (
            f'{table} has no season column and cannot be joined to '
            f'{game_table}')
    game_kind = first_match(game_names, TYPE_REF)
    clause = (f'{quote(table)} JOIN {quote(game_table)} ON '
              f'{quote(table)}.{quote(left)} = '
              f'{quote(game_table)}.{quote(right)}')
    return (clause, f'{quote(game_table)}.{quote(game_season)}',
            f'{quote(game_table)}.{quote(game_kind)}' if game_kind
            else 'NULL',
            f'{table} has no season column; joined to {game_table} on '
            f'{left} = {right}')


def player_games_by_season(connection, audits: dict, roles: dict) -> tuple:
    """Box-score counts and per-statistic completeness, per season."""
    role = roles.get('player_game') or {}
    table = role.get('table')
    if not table:
        return {}, 'no player-game table was found'
    clause, season_expression, type_expression, note = _season_join(
        audits, table, roles)
    if not clause:
        return {}, note

    names = audits[table]['column_names']
    player = first_match(names, PLAYER_REF)
    game = first_match(names, GAME_REF)
    stats = {label: first_match(names, candidates)
             for label, candidates in STAT_COLUMNS.items()}
    stats = {label: column for label, column in stats.items() if column}

    pieces = [f'{season_expression} AS season_raw',
              f'{type_expression} AS type_raw', 'COUNT(*) AS lines']
    if player:
        pieces.append(f'COUNT(DISTINCT {quote(table)}.{quote(player)}) '
                      'AS players')
    if game:
        pieces.append(f'COUNT(DISTINCT {quote(table)}.{quote(game)}) '
                      'AS games')
    for label, column in stats.items():
        pieces.append(
            f'SUM(CASE WHEN {quote(table)}.{quote(column)} IS NOT NULL '
            f'THEN 1 ELSE 0 END) AS stat_{label}')

    sql = (f"SELECT {', '.join(pieces)} FROM {clause} "
           'GROUP BY season_raw, type_raw')
    seasons: dict[int, dict] = {}
    for row in connection.execute(sql):
        year, phase = _season_of_row(row['season_raw'], row['type_raw'])
        if year is None:
            continue
        bucket = seasons.setdefault(year, {
            'player_games': 0, 'players': 0, 'games_with_player_rows': 0,
            'player_playoff_games': 0,
            'stats': {label: 0 for label in stats}})
        if phase in ('preseason', 'all-star'):
            continue
        bucket['player_games'] += row['lines']
        if 'players' in row.keys():
            bucket['players'] = max(bucket['players'], row['players'] or 0)
        if 'games' in row.keys():
            bucket['games_with_player_rows'] += row['games'] or 0
        if phase in ('postseason', 'play-in'):
            bucket['player_playoff_games'] += row['lines']
        for label in stats:
            bucket['stats'][label] += row[f'stat_{label}'] or 0
    return seasons, f'{note}; statistics read from {sorted(stats)}'


def simple_counts_by_season(connection, audits: dict, roles: dict,
                            role: str) -> dict:
    """Row counts per season for a season-grained table."""
    table = (roles.get(role) or {}).get('table')
    if not table:
        return {}
    names = audits[table]['column_names']
    season = first_match(names, SEASON_REF)
    if not season:
        return {}
    counts: dict[int, int] = {}
    for row in connection.execute(
            f'SELECT {quote(season)} AS season_raw, COUNT(*) AS n '
            f'FROM {quote(table)} GROUP BY 1'):
        year, _, _ = normalize_season(row['season_raw'])
        if year is None:
            continue
        counts[year] = counts.get(year, 0) + row['n']
    return counts


def pbp_games_by_season(connection, audits: dict, roles: dict) -> dict:
    """How many games of each season have play-by-play."""
    table = (roles.get('play_by_play') or {}).get('table')
    if not table:
        return {}
    clause, season_expression, _, _ = _season_join(audits, table, roles)
    if not clause:
        return {}
    names = audits[table]['column_names']
    game = first_match(names, GAME_REF)
    if not game:
        return {}
    counts: dict[int, int] = {}
    for row in connection.execute(
            f'SELECT {season_expression} AS season_raw, '
            f'COUNT(DISTINCT {quote(table)}.{quote(game)}) AS n '
            f'FROM {clause} GROUP BY 1'):
        year, _, _ = normalize_season(row['season_raw'])
        if year is None:
            continue
        counts[year] = counts.get(year, 0) + row['n']
    return counts


def coverage_by_season(connection, audits: dict, roles: dict) -> tuple:
    """The season-by-season matrix, and the notes behind it."""
    notes = []
    games, unmapped = games_by_season(connection, audits, roles)
    if unmapped:
        worst = sorted(unmapped.items(), key=lambda pair: -pair[1])[:8]
        notes.append(
            f'{sum(unmapped.values()):,} game rows carry a season label '
            'this audit could not read, so they appear in NO season of the '
            'matrix: '
            + ', '.join(f'{label} ({count:,} rows)'
                        for label, count in worst))
    box, box_note = player_games_by_season(connection, audits, roles)
    notes.append(box_note)
    seasons_rows = simple_counts_by_season(connection, audits, roles,
                                           'player_season')
    pbp = pbp_games_by_season(connection, audits, roles)

    # A count is zero only when the table that would hold it EXISTS and
    # holds nothing for the season; where the whole table is absent the
    # count is NULL, because nobody measured it. This is the same
    # distinction the coverage fractions make, applied to the counts.
    def present(role):
        return bool((roles.get(role) or {}).get('table'))

    def count(value, role):
        if value:
            return value
        return 0 if present(role) else None

    years = sorted(set(games) | set(box) | set(seasons_rows) | set(pbp))
    matrix = []
    for year in years:
        game = games.get(year, {})
        lines = box.get(year, {})
        stats = lines.get('stats', {})
        team_games = game.get('team_games') or 0
        player_games = lines.get('player_games') or 0
        row = {
            'season': year,
            'season_label': f'{year - 1}-{str(year)[-2:]}',
            'league': 'NBA/BAA',
            'teams': count(game.get('teams'), 'team_game'),
            'players': count(lines.get('players'), 'player_game'),
            'team_games': count(team_games, 'team_game'),
            'regular_season_games': count(game.get('regular_games'),
                                          'team_game'),
            'preseason_or_allstar_games': count(game.get('preseason_games'),
                                                'team_game'),
            'player_games': count(player_games, 'player_game'),
            'games_with_player_rows': count(
                lines.get('games_with_player_rows'), 'player_game'),
            'player_game_coverage': (
                ratio(lines.get('games_with_player_rows') or 0, team_games)
                if present('player_game') else None),
            'player_season_records': count(seasons_rows.get(year),
                                           'player_season'),
            'playoff_games': count(game.get('playoff_games'), 'team_game'),
            'player_playoff_games': count(lines.get('player_playoff_games'),
                                          'player_game'),
            'scores_coverage': ratio(game.get('with_scores') or 0, team_games),
            'dates_coverage': ratio(game.get('with_dates') or 0, team_games),
            'possessions_coverage': (
                ratio(pbp.get(year, 0), team_games)
                if present('play_by_play') else None),
            'impact_coverage': None,
        }
        for label in STAT_COLUMNS:
            key = f'{label}_coverage'
            if key in COVERAGE_COLUMNS:
                row[key] = ratio(stats.get(label, 0), player_games)
        for column in COVERAGE_COLUMNS:
            row.setdefault(column, None)
        # Advanced impact: plus/minus is the only impact evidence a box
        # score can carry, so it stands in for `impact_coverage` and is
        # reported under its own name as well rather than being dressed up.
        row['impact_coverage'] = row.get('plus_minus_coverage')
        for use_case in TIER_RULES:
            row[f'tier_{use_case}'] = tier_for(row, use_case)
        row['coverage_tier'] = min(
            (row['tier_team_elo'], row['tier_player_profiles']),
            key=lambda tier: 'ABC'.find(tier) if tier in 'ABC' else 9)
        matrix.append(row)
    return matrix, notes


# ------------------------------------------------------------- CSV auditing

def audit_csv(path: Path, *, max_bytes: int | None = None) -> dict:
    """A CSV's shape and null rates, in one streaming pass."""
    record = {'file': Path(path).name, 'bytes': Path(path).stat().st_size,
              'rows': 0, 'columns': [], 'null_rate_by_column': {},
              'skipped': None}
    if max_bytes is not None and record['bytes'] > max_bytes:
        record['skipped'] = (
            f"larger than the {max_bytes} byte budget for CSV auditing; the "
            'same data is audited in the dataset database')
        return record
    empties: dict[str, int] = {}
    with open(path, newline='', encoding='utf-8', errors='replace') as handle:
        reader = csv.reader(handle)
        try:
            header = next(reader)
        except StopIteration:
            return record
        record['columns'] = header
        empties = {name: 0 for name in header}
        for fields in reader:
            record['rows'] += 1
            for index, name in enumerate(header):
                if index >= len(fields) or fields[index].strip() == '':
                    empties[name] += 1
    record['null_rate_by_column'] = {
        name: ratio(count, record['rows']) for name, count in empties.items()}
    return record


# ----------------------------------------------------------------- reports

def audit_database(path: Path) -> dict:
    """Every table of one dataset database, plus the roles they fill."""
    connection = connect_readonly(path)
    try:
        names = table_names(connection)
        audits = [audit_table(connection, name) for name in names]
        by_name = {audit['table']: audit for audit in audits}
        roles = classify_tables(audits)

        # A duplicate count needs a key, and the role is what suggests one.
        natural = {}
        for role, found in roles.items():
            table = found.get('table')
            if not table:
                continue
            names_of = by_name[table]['column_names']
            if role == 'player_game':
                natural[table] = [c for c in (first_match(names_of,
                                                          PLAYER_REF),
                                              first_match(names_of, GAME_REF))
                                  if c]
            elif role == 'player_season':
                natural[table] = [c for c in (first_match(names_of,
                                                          PLAYER_REF),
                                              first_match(names_of,
                                                          SEASON_REF),
                                              first_match(names_of, TEAM_REF))
                                  if c]
            elif role in ('team_game', 'person', 'team'):
                key = by_name[table]['primary_key_candidates'][:1]
                natural[table] = key or None

        for audit in audits:
            key = (audit['declared_primary_key']
                   or natural.get(audit['table'])
                   or audit['primary_key_candidates'][:1])
            count_duplicates(connection, audit['table'], audit, key or None)

        # Foreign-key candidates: an id-ish column that is some other
        # table's key candidate. Declared keys are reported separately,
        # because a dataframe export usually declares none.
        keys = {}
        for audit in audits:
            for name in (audit['declared_primary_key']
                         or audit['primary_key_candidates']):
                keys.setdefault(name.lower(), []).append(audit['table'])
        for audit in audits:
            candidates = []
            for name in audit['column_names']:
                owners = [t for t in keys.get(name.lower(), [])
                          if t != audit['table']]
                if owners and id_like(name):
                    candidates.append({'column': name, 'matches': owners})
            audit['foreign_key_candidates'] = candidates

        matrix, notes = coverage_by_season(connection, by_name, roles)
    finally:
        connection.close()

    return {'file': Path(path).name, 'tables': audits, 'roles': roles,
            'coverage': matrix, 'notes': notes}


def season_gaps(coverage: list[dict]) -> list[dict]:
    """Seasons the dataset does not actually hold a season of.

    A season with playoff games and no regular-season games is not a short
    season; it is a hole. The first full audit had seven of them and they
    had to be read off a table of 77 rows, which is how a gap gets taken
    for a quirk.
    """
    gaps = []
    for row in coverage:
        regular = row.get('regular_season_games')
        playoff = row.get('playoff_games') or 0
        total = row.get('team_games') or 0
        if regular:
            continue
        gaps.append({
            'season': row['season_label'],
            'team_games': total,
            'playoff_games': playoff,
            'what': ('playoff games only' if playoff else
                     'no games of any kind'),
        })
    return gaps


def copy_disagreements(databases: list[dict], csvs: list[dict]) -> list[dict]:
    """Where the dataset's two copies of a table do not agree.

    This dataset ships each table twice, as a database and as a CSV. They
    are not the same size, and a later ingest that reads one while a
    measurement was taken from the other would be reconciling a difference
    nobody had recorded.
    """
    tables = {}
    for database in databases:
        for audit in database['tables']:
            tables[audit['table']] = audit['rows']
    found = []
    for record in csvs:
        if record.get('skipped'):
            continue
        name = Path(record['file']).stem
        if name in tables and tables[name] != record['rows']:
            found.append({'table': name, 'database_rows': tables[name],
                          'csv_rows': record['rows'],
                          'difference': record['rows'] - tables[name]})
    return sorted(found, key=lambda row: -abs(row['difference']))


def licensing(manifest: dict) -> dict:
    """What is known about the licence, and what still has to be decided."""
    stated = (manifest.get('provenance') or {}).get('license')
    questions = [
        'Dataset licence, as Kaggle states it',
        'Provenance of the underlying data (which upstream source it was '
        'collected from)',
        'Attribution required on a published page',
        'Whether the raw files may be redistributed (i.e. committed here)',
        'Whether derived statistics may be published',
    ]
    return {
        'license_as_stated': stated,
        'resolved': bool(stated),
        'open_questions': questions,
        'position_until_resolved': (
            'Raw files stay out of git history and nothing derived from this '
            'dataset is published until the licence is reviewed.'),
    }


def write_reports(out_dir: Path, manifest: dict, databases: list[dict],
                  csvs: list[dict]) -> dict:
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)

    schema = {
        'generated_at': datetime.now(timezone.utc).isoformat(
            timespec='seconds'),
        'dataset': manifest.get('dataset'),
        'databases': databases,
        'csv_files': csvs,
        'licensing': licensing(manifest),
    }
    (out / 'schema_audit.json').write_text(
        json.dumps(schema, indent=2, sort_keys=True, default=str) + '\n')

    coverage = []
    for database in databases:
        coverage.extend(database['coverage'])
    coverage.sort(key=lambda row: row['season'])
    with open(out / 'coverage_by_season.csv', 'w', newline='') as handle:
        writer = csv.DictWriter(handle, fieldnames=list(COVERAGE_COLUMNS),
                                extrasaction='ignore')
        writer.writeheader()
        for row in coverage:
            writer.writerow({key: ('' if row.get(key) is None
                                   else row.get(key))
                             for key in COVERAGE_COLUMNS})

    (out / 'historical_audit.md').write_text(
        render_markdown(manifest, databases, csvs, coverage))
    return {'coverage_rows': len(coverage), 'out_dir': str(out),
            'season_gaps': len(season_gaps(coverage)),
            'copy_disagreements': len(copy_disagreements(databases, csvs))}


def render_markdown(manifest: dict, databases: list[dict], csvs: list[dict],
                    coverage: list[dict]) -> str:
    provenance_ = manifest.get('provenance') or {}
    lines = [
        '# NBA historical dataset audit',
        '',
        f"Dataset: `{manifest.get('dataset')}` "
        f"({manifest.get('dataset_url')})",
        f"Acquired: {manifest.get('acquired_at')} via "
        f"{manifest.get('acquired_via')}",
        f"Version as Kaggle states it: {provenance_.get('version')}; "
        f"last updated {provenance_.get('last_updated')}",
        f"Licence as Kaggle states it: "
        f"{provenance_.get('license') or 'not stated'}",
        f"Files: {manifest.get('file_count')}, "
        f"{(manifest.get('total_bytes') or 0) / 1e9:.2f} GB",
        '',
        'Every figure below is measured from the files whose SHA-256 hashes '
        'are in `dataset_manifest.json`. A blank cell is a measurement that '
        'does not exist, never a zero.',
        '',
    ]

    if coverage:
        years = [row['season'] for row in coverage]
        gaps = season_gaps(coverage)
        lines += [
            '## Headline',
            '',
            f'- Seasons: **{min(years)}-{max(years)}** '
            f'({len(coverage)} season rows)',
            f"- Team games: **{sum(r['team_games'] or 0 for r in coverage):,}**",
            f"- Player-game rows: "
            f"**{sum(r['player_games'] or 0 for r in coverage):,}**",
            f"- Player-season rows: "
            f"**{sum(r['player_season_records'] or 0 for r in coverage):,}**",
            f"- Playoff games: "
            f"**{sum(r['playoff_games'] or 0 for r in coverage):,}**",
            f"- Regular-season games: "
            f"**{sum(r['regular_season_games'] or 0 for r in coverage):,}**",
            '',
        ]
        if gaps:
            lines += [
                f'### {len(gaps)} seasons the dataset does not hold a '
                'season of', '',
                'A season with playoff games and no regular-season games is '
                'not a short season; it is a hole. These are not rows that '
                'failed to map -- the notes below report that count '
                'separately.', '',
                '| season | team games | playoff games | what is there |',
                '| --- | --- | --- | --- |']
            lines += [
                f"| {gap['season']} | {gap['team_games']} | "
                f"{gap['playoff_games']} | {gap['what']} |" for gap in gaps]
            lines.append('')

    for database in databases:
        lines += [f"## Database `{database['file']}`", '']
        lines += ['### Roles', '',
                  '| role | table | rows | matched on |',
                  '| --- | --- | --- | --- |']
        for role, found in database['roles'].items():
            table = found.get('table')
            matched = ', '.join(found.get('matched_required', []) or [])
            lines.append(
                f"| {role} ({found['what']}) | "
                f"{'`' + table + '`' if table else '**none found**'} | "
                f"{found.get('rows', '') or ''} | {matched} |")
        absent = [(role, found) for role, found in database['roles'].items()
                  if not found.get('table')]
        if absent:
            lines += ['',
                      'Roles nothing in this dataset fills, and what came '
                      'closest:', '']
            for role, found in absent:
                near = found.get('near_misses') or []
                if near:
                    for candidate in near:
                        lines.append(
                            f"- **{role}**: `{candidate['table']}` has the "
                            f"identifiers ({candidate['rows']:,} rows) but "
                            'carries no '
                            + ' or '.join(candidate['missing_evidence'])
                            + f" -- so it cannot serve as {found['what']}.")
                else:
                    lines.append(f'- **{role}**: no table came close.')
        lines += ['', '### Tables', '',
                  '| table | rows | columns | duplicates (basis) | '
                  'dates | seasons |', '| --- | --- | --- | --- | --- | --- |']
        for audit in database['tables']:
            dates = audit['date_range'] or {}
            seasons = audit['season_range'] or {}
            lines.append(
                f"| `{audit['table']}` | {audit['rows']:,} | "
                f"{len(audit['column_names'])} | "
                f"{audit['duplicates'] if audit['duplicates'] is not None else '—'}"
                f" ({audit['duplicate_basis']}) | "
                f"{dates.get('earliest', '') or ''} … "
                f"{dates.get('latest', '') or ''} | "
                f"{seasons.get('earliest', '') or ''}-"
                f"{seasons.get('latest', '') or ''} |")
        if database['notes']:
            lines += ['', '### Notes', '']
            lines += [f'- {note}' for note in database['notes']]
        lines.append('')

    disagreements = copy_disagreements(databases, csvs)
    if disagreements:
        lines += ['## The two copies do not agree', '',
                  'This dataset ships each table twice, as a database and '
                  'as a CSV. Where the two disagree, a measurement taken '
                  'from one and an ingest reading the other would differ by '
                  'this much with nothing recording why.', '',
                  '| table | rows in nba.sqlite | rows in the CSV | '
                  'difference |', '| --- | --- | --- | --- |']
        lines += [
            f"| `{row['table']}` | {row['database_rows']:,} | "
            f"{row['csv_rows']:,} | {row['difference']:+,} |"
            for row in disagreements]
        lines.append('')

    if csvs:
        lines += ['## CSV files', '', '| file | rows | columns | audited |',
                  '| --- | --- | --- | --- |']
        for record in csvs:
            lines.append(
                f"| `{record['file']}` | {record['rows']:,} | "
                f"{len(record['columns'])} | "
                f"{'no — ' + record['skipped'] if record['skipped'] else 'yes'}"
                ' |')
        lines.append('')

    if coverage:
        lines += ['## Coverage by season', '',
                  '| season | team games | regular | playoff | '
                  'player-game rows | box coverage | minutes | points | '
                  'reb/ast | stl/blk/tov | pbp | tier |',
                  '| --- | --- | --- | --- | --- | --- | --- | --- | --- | '
                  '--- | --- | --- |']

        def show(value):
            return '' if value is None else f'{value:.3f}'

        for row in coverage:
            defence = '/'.join(show(row[f'{s}_coverage'])
                               for s in ('steals', 'blocks', 'turnovers'))
            lines.append(
                f"| {row['season_label']} | {row['team_games'] or ''} | "
                f"{row['regular_season_games'] or ''} | "
                f"{row['playoff_games'] or ''} | "
                f"{row['player_games'] or ''} | "
                f"{show(row['player_game_coverage'])} | "
                f"{show(row['minutes_coverage'])} | "
                f"{show(row['points_coverage'])} | "
                f"{show(row['rebounds_coverage'])}/"
                f"{show(row['assists_coverage'])} | {defence} | "
                f"{show(row['possessions_coverage'])} | "
                f"{row['coverage_tier']} |")
        lines.append('')

    licence = licensing(manifest)
    lines += ['## Licensing', '',
              f"- Stated licence: {licence['license_as_stated'] or 'NOT STATED'}",
              f"- Position until resolved: {licence['position_until_resolved']}",
              '', 'Open questions:', '']
    lines += [f'- {question}' for question in licence['open_questions']]
    lines.append('')
    return '\n'.join(lines)


def main(argv: list[str] | None = None) -> int:
    import argparse

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--raw', default='data/raw/nba/kaggle',
                        help='Where the dataset was downloaded to.')
    parser.add_argument('--manifest',
                        default='reports/nba_historical/dataset_manifest.json')
    parser.add_argument('--out', default='reports/nba_historical')
    parser.add_argument('--print-report', action='store_true',
                        help='Also print the markdown report to stdout.')
    parser.add_argument('--csv-budget-bytes', type=int, default=512_000_000,
                        help='Audit CSVs up to this size each; larger ones '
                             'are reported as skipped.')
    args = parser.parse_args(argv)

    raw = Path(args.raw)
    if not raw.exists():
        print(f'::error::Nothing downloaded at {raw}')
        return 2
    manifest_path = Path(args.manifest)
    manifest = (json.loads(manifest_path.read_text())
                if manifest_path.exists() else {'dataset': 'unknown'})

    databases, csvs = [], []
    for path in sorted(p for p in raw.rglob('*') if p.is_file()):
        kind = file_kind(path)
        if kind == 'sqlite':
            print(f'Auditing database {path.name} …')
            databases.append(audit_database(path))
        elif kind == 'csv':
            print(f'Auditing CSV {path.name} …')
            csvs.append(audit_csv(path, max_bytes=args.csv_budget_bytes))

    if not databases and not csvs:
        print('::error::The download contained no database and no CSV.')
        return 1

    written = write_reports(Path(args.out), manifest, databases, csvs)
    if args.print_report:
        # The artifact store is not reachable from every place this gets
        # read from, and a measurement nobody can read is not a finding.
        print()
        print((Path(args.out) / 'historical_audit.md').read_text())
    coverage = [row for database in databases for row in database['coverage']]
    print(f"Wrote {written['coverage_rows']} season rows to "
          f"{written['out_dir']}")
    if coverage:
        years = [row['season'] for row in coverage]
        print(f'Seasons {min(years)}-{max(years)}; '
              f"{sum(r['team_games'] or 0 for r in coverage):,} team games; "
              f"{sum(r['player_games'] or 0 for r in coverage):,} "
              'player-game rows')
    else:
        print('::warning::No season coverage could be derived. The role '
              'report in schema_audit.json says which tables were found.')
    return 0


if __name__ == '__main__':
    sys.exit(main())
