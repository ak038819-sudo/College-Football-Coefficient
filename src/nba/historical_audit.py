"""Read-only, full-scan source inventory. Does not import NBA store or loaders.

Coverage is per source table, never summed over overlapping CSV/SQLite exports.
Tier B means observed basic data, NOT validated model eligibility. No Tier A is
awarded automatically. Unknown structures remain explicitly unclassified.
"""
import argparse
import csv
from datetime import datetime, timezone
import json
from pathlib import Path
import re
import sqlite3
import tempfile

from .historical_source import inventory

STAT_ALIASES = {
    'minutes': ('min', 'minutes', 'minutes_played'), 'points': ('pts', 'points'),
    'rebounds': ('reb', 'rebounds', 'total_rebounds'), 'assists': ('ast', 'assists'),
    'steals': ('stl', 'steals'), 'blocks': ('blk', 'blocks'),
    'turnovers': ('tov', 'to', 'turnovers'),
    'possessions': ('poss', 'possessions'),
    'impact': ('net_points', 'rapm', 'epm', 'lebron'),
}
PLAYER = ('player_id', 'person_id', 'playerid', 'personid')
TEAM = ('team_id', 'team_id_home', 'team_id_away', 'home_team_id', 'away_team_id', 'teamid')
GAME = ('game_id', 'gameid')
SEASON = ('season_id', 'season', 'season_year', 'season_label')


def qi(name):
    return '"' + name.replace('"', '""') + '"'


def season_end(value):
    """NBA Stats 2YYYY/4YYYY and YYYY-YY use starting year; bare years unknown."""
    if value is None:
        return None
    text = str(value).strip()
    match = re.fullmatch(r'([1245])(\d{4})', text)
    if match and 1946 <= int(match[2]) <= 2200:
        return int(match[2]) + 1
    match = re.fullmatch(r'(\d{4})[-/](\d{2}|\d{4})', text)
    if match and 1946 <= int(match[1]) <= 2200:
        start, end = int(match[1]), int(match[2])
        if end == start + 1 or (len(match[2]) == 2 and end == (start + 1) % 100):
            return start + 1
    return None


def phase(value, season):
    text = str(value or '').strip().lower()
    known = {'regular season': 'regular', 'regular': 'regular',
             'playoffs': 'postseason', 'postseason': 'postseason',
             'pre season': 'preseason', 'preseason': 'preseason',
             'all star': 'exhibition', 'all-star': 'exhibition',
             'playin': 'playin', 'play-in': 'playin'}
    if text in known:
        return known[text]
    s = str(season or '').strip()
    if re.fullmatch(r'[1245]\d{4}', s):
        return {'1': 'preseason', '2': 'regular', '4': 'postseason', '5': 'exhibition'}[s[0]]
    return 'unknown'


def present(column):
    c = qi(column)
    return f"({c} IS NOT NULL AND trim(CAST({c} AS TEXT)) <> '' AND lower(trim(CAST({c} AS TEXT))) NOT IN ('nan','null','none','n/a','na'))"


def choose(columns, aliases):
    return next((columns[a] for a in aliases if a in columns), None)


def classify(name, columns):
    """Conservative grain inference; event tables never imply player box scores."""
    lower = name.lower()
    player = choose(columns, PLAYER)
    if not player and lower in ('player', 'players'):
        player = choose(columns, ('id',))
    game = choose(columns, GAME)
    season = choose(columns, SEASON)
    team = choose(columns, TEAM)
    if not team and lower in ('team', 'teams'):
        team = choose(columns, ('id',))
    stats = any(choose(columns, a) for a in STAT_ALIASES.values())
    # Wide team-game rows have stat suffixes; these are not player stats.
    wide = any(c in columns for c in ('pts_home', 'pts_away'))
    event = any(token in lower for token in ('play_by_play', 'playbyplay', 'pbp', 'event', 'shot'))
    if event:
        grain = 'event'
    elif player and game and stats:
        grain = 'player_game'
    elif game and team and (stats or wide):
        grain = 'team_game'
    elif player and season and stats:
        grain = 'player_season'
    elif team and season and stats:
        grain = 'team_season'
    elif player and not game and not season:
        grain = 'player_identity'
    elif team and not game and not season:
        grain = 'team_identity'
    else:
        grain = 'unclassified'
    return grain, player, team, game, season


def table_audit(db, table, source):
    db.create_function('season_end', 1, season_end, deterministic=True)
    db.create_function('phase', 2, phase, deterministic=True)
    info = list(db.execute(f'PRAGMA table_info({qi(table)})'))
    cols = [r[1] for r in info]
    lookup = {c.lower(): c for c in cols}
    if len(lookup) != len(cols):
        raise ValueError('Case-colliding columns')
    grain, player, team, game, season = classify(table, lookup)
    target = qi(table)
    total = db.execute(f'SELECT count(*) FROM {target}').fetchone()[0]
    nulls = db.execute('SELECT ' + ','.join(f'sum(NOT {present(c)})' for c in cols) + f' FROM {target}').fetchone()
    duplicate = total - db.execute(f'SELECT count(*) FROM (SELECT DISTINCT * FROM {target})').fetchone()[0]
    distinct = {}
    for label, aliases in [('players', PLAYER), ('teams', TEAM), ('games', GAME)]:
        matched = [lookup[c] for c in aliases if c in lookup]
        special = {'players': player, 'teams': team, 'games': game}[label]
        if special and special not in matched:
            matched.append(special)
        union = ' UNION '.join(f'SELECT DISTINCT CAST({qi(c)} AS TEXT) AS id FROM {target} WHERE {present(c)}' for c in matched)
        distinct[label] = db.execute(f'SELECT count(*) FROM ({union})').fetchone()[0] if union else None
    ranges = {}
    for c in cols:
        if 'date' in c.lower() or c == season:
            ranges[c] = db.execute(f'SELECT min({qi(c)}), max({qi(c)}) FROM {target} WHERE {present(c)}').fetchone()
    pk = [r[1] for r in info if r[5]]
    candidates = []
    for keys in ([player, game], [game, team], [player, season, team], [player], [game], [team]):
        if not all(keys) or keys in candidates:
            continue
        fields = ','.join(qi(k) for k in keys)
        count = db.execute(f'SELECT count(*) FROM (SELECT DISTINCT {fields} FROM {target})').fetchone()[0]
        complete = db.execute(f'SELECT count(*) FROM {target} WHERE ' + ' AND '.join(present(k) for k in keys)).fetchone()[0]
        if total and count == total and complete == total:
            candidates.append(keys)
    observed_types = {c: [r[0] for r in db.execute(f'SELECT DISTINCT typeof({qi(c)}) FROM {target}')] for c in cols}
    record = {'source': source, 'table': table, 'row_count': total, 'grain_candidate': grain,
              'columns': [{'name': r[1], 'declared_type': r[2], 'observed_types': observed_types[r[1]]} for r in info],
              'primary_key': pk, 'primary_key_candidates': candidates,
              'foreign_keys': [list(r) for r in db.execute(f'PRAGMA foreign_key_list({target})')],
              'foreign_key_candidates': [c for c in cols if c.lower().endswith('_id')],
              'foreign_key_candidate_note': 'Names only; cross-table referential validation pending',
              'unique_counts': distinct, 'duplicate_record_count': duplicate,
              'null_rates': {c: (n or 0) / total if total else None for c, n in zip(cols, nulls)},
              'raw_ranges': ranges, 'null_rates_by_season': {}, 'coverage': [],
              'schema_signature': __import__('hashlib').sha256(json.dumps([(r[1], r[2]) for r in info]).encode()).hexdigest()}
    if not season:
        record['season_status'] = 'No explicit season column; no calendar-year inference'
        return record
    season_expr = qi(season)
    type_col = choose(lookup, ('season_type', 'season_type_name'))
    phase_expr = f'phase({qi(type_col) if type_col else "NULL"}, {season_expr})'
    league_col = choose(lookup, ('league', 'league_id', 'league_name'))
    league_expr = f'CAST({qi(league_col)} AS TEXT)' if league_col else "'unknown'"
    groups = list(db.execute(f'SELECT DISTINCT {season_expr}, {phase_expr}, {league_expr} FROM {target} ORDER BY 1,2,3'))
    for raw_season, scope, league in groups:
        where = f'{season_expr} IS ? AND {phase_expr} IS ? AND {league_expr} IS ?'
        params = (raw_season, scope, league)
        n = db.execute(f'SELECT count(*) FROM {target} WHERE {where}', params).fetchone()[0]
        counts = db.execute('SELECT '+','.join(f'sum({present(c)})' for c in cols)+f' FROM {target} WHERE {where}', params).fetchone()
        coverage = dict(zip(cols, counts))
        key = json.dumps([raw_season, scope, league])
        record['null_rates_by_season'][key] = {c: 1 - (v or 0) / n for c, v in coverage.items()}
        row = {'source': source, 'table': table, 'season': season_end(raw_season),
               'source_season': raw_season, 'league': league or 'unknown', 'scope': scope,
               'grain': grain, 'rows': n, 'teams': None, 'players': None, 'games': None,
               'team_games': None, 'player_games': None, 'player_season_records': None,
               'playoff_games': None, 'player_playoff_games': None}
        for label, aliases, fallback in [('players', PLAYER, player), ('teams', TEAM, team), ('games', GAME, game)]:
            matched = [lookup[a] for a in aliases if a in lookup]
            if fallback and fallback not in matched:
                matched.append(fallback)
            if matched:
                union = ' UNION '.join(f'SELECT DISTINCT CAST({qi(c)} AS TEXT) AS id FROM {target} WHERE {where} AND {present(c)}' for c in matched)
                row[label] = db.execute(f'SELECT count(*) FROM ({union})', params * len(matched)).fetchone()[0]
        def count_keys(keys):
            if not all(keys):
                return None
            return db.execute('SELECT count(*) FROM (SELECT DISTINCT ' + ','.join(qi(k) for k in keys) + f' FROM {target} WHERE {where} AND ' + ' AND '.join(present(k) for k in keys) + ')', params).fetchone()[0]
        if grain == 'player_game':
            row['player_games'] = count_keys([player, game])
            row['player_playoff_games'] = row['player_games'] if scope == 'postseason' else None
        if grain == 'team_game':
            # A wide row describes two teams; derive distinct game/team pairs.
            team_cols = [lookup[a] for a in TEAM if a in lookup]
            union = ' UNION '.join(f'SELECT DISTINCT {qi(game)}, {qi(c)} FROM {target} WHERE {where} AND {present(game)} AND {present(c)}' for c in team_cols)
            row['team_games'] = db.execute(f'SELECT count(*) FROM ({union})', params * len(team_cols)).fetchone()[0]
        if grain == 'player_season':
            row['player_season_records'] = n  # source rows include TOT/team splits; never sum career stats here
        if grain in ('team_game', 'player_game') and scope == 'postseason':
            row['playoff_games'] = row['games']
        for stat, aliases in STAT_ALIASES.items():
            c = choose(lookup, aliases)
            matched = [c] if c else [lookup[a+s] for a in aliases for s in ('_home','_away') if a+s in lookup]
            row[stat+'_coverage'] = sum(coverage[c] or 0 for c in matched)/(n*len(matched)) if matched else None
        shooting = [choose(lookup, (a,)) for a in ('fgm','fga','ftm','fta')]
        if all(shooting):
            val = db.execute('SELECT sum(' + ' AND '.join(present(c) for c in shooting) + f') FROM {target} WHERE {where}', params).fetchone()[0]
            row['shooting_coverage'] = val / n
        else:
            row['shooting_coverage'] = None
        row['basic_stats_tier'] = 'B' if grain in ('player_game','player_season','team_game','team_season') and row['season'] else 'C'
        row['team_elo_tier'] = 'C' if grain == 'team_game' else 'Unavailable'
        row['player_norms_tier'] = 'C' if grain in ('player_game','player_season') else 'Unavailable'
        row['ean_tier'] = 'Unavailable'
        row['coverage_tier'] = row['basic_stats_tier']
        row['validation_status'] = 'Observed only; league, completeness, splits, identity and model validity require review'
        record['coverage'].append(row)
    normalized = [r['season'] for r in record['coverage'] if r['season'] is not None]
    record['normalized_season_range'] = [min(normalized), max(normalized)] if normalized else [None, None]
    record['season_classification_counts'] = {scope: sum(r['rows'] for r in record['coverage'] if r['scope'] == scope) for scope in sorted({r['scope'] for r in record['coverage']})}
    return record


def import_text(db, path):
    """Scratch SQLite only. Text remains text; missing stats never become zero."""
    if path.suffix.lower() == '.csv':
        stream = path.open(encoding='utf-8-sig', newline='')
        reader = csv.DictReader(stream)
        columns = reader.fieldnames
        rows = reader
    else:
        stream = path.open(encoding='utf-8-sig')
        if path.suffix.lower() in ('.jsonl', '.ndjson'):
            rows = (json.loads(line) for line in stream if line.strip())
            first = next(rows, None)
            if first is None:
                stream.close()
                raise ValueError('Empty JSONL has no schema')
            import itertools
            rows = itertools.chain([first], rows)
        else:
            data = json.load(stream)
            if not isinstance(data, list) or not data or not all(isinstance(r, dict) for r in data):
                stream.close()
                raise ValueError('JSON is not a nonempty flat record array')
            rows = iter(data)
            first = data[0]
        columns = list(first)
    if not columns or len(set(c.lower() for c in columns)) != len(columns):
        stream.close()
        raise ValueError('Missing or duplicate columns')
    table = path.stem
    db.execute(f'CREATE TABLE {qi(table)} (' + ','.join(qi(c)+' TEXT' for c in columns)+')')
    statement = f'INSERT INTO {qi(table)} VALUES (' + ','.join('?' for _ in columns)+')'
    try:
        for row in rows:
            if set(row) != set(columns):
                raise ValueError('Record schema changed inside file')
            values = []
            for c in columns:
                value = row[c]
                if isinstance(value, (dict, list)):
                    raise ValueError('Nested JSON requires an explicit adapter')
                values.append(value)
            db.execute(statement, values)
        db.commit()
    finally:
        stream.close()
    return table


def audit(raw, out):
    raw, out = Path(raw).resolve(), Path(out).resolve()
    if raw == out or raw in out.parents:
        raise ValueError('Reports must be outside source directory')
    out.mkdir(parents=True, exist_ok=True)
    files = inventory(raw)
    tables, errors = [], []
    for item in files:
        path = raw / item['path']
        with path.open('rb') as stream:
            sqlite = stream.read(16) == b'SQLite format 3\x00'
        try:
            if sqlite:
                # mode=ro guarantees neither migration nor accidental file creation.
                db = sqlite3.connect(path.as_uri()+'?mode=ro', uri=True)
                try:
                    db.execute('PRAGMA query_only=ON')
                    names = [r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'")]
                    for name in names:
                        tables.append(table_audit(db, name, item['path']))
                finally:
                    db.close()
            elif path.suffix.lower() in ('.csv','.json','.jsonl','.ndjson'):
                with tempfile.TemporaryDirectory(prefix='nba-audit-') as temp:
                    with sqlite3.connect(str(Path(temp)/'scratch.db')) as db:
                        name = import_text(db, path)
                        tables.append(table_audit(db, name, item['path']))
            else:
                errors.append({'source': item['path'], 'status': 'unsupported_format',
                               'detail': 'Inventoried and hashed; requires explicit reader'})
        except (ValueError, sqlite3.Error, UnicodeError, csv.Error) as error:
            errors.append({'source': item['path'], 'status': 'audit_failed', 'detail': str(error)})
    coverage = [row for t in tables for row in t['coverage']]
    if coverage:
        with (out/'coverage_by_season.csv').open('w', newline='') as stream:
            writer = csv.DictWriter(stream, fieldnames=list(coverage[0]))
            writer.writeheader()
            writer.writerows(coverage)
    else:
        (out/'coverage_by_season.csv').write_text('source,table,season,source_season,league,scope,coverage_tier\n')
    manifest_path = out/'dataset_manifest.json'
    manifest = json.loads(manifest_path.read_text()) if manifest_path.exists() else {'dataset': 'local-unverified', 'metadata': {}}
    if manifest.get('files') and manifest['files'] != files:
        raise ValueError('Source hashes changed since acquisition')
    manifest['files'] = files
    manifest_path.write_text(json.dumps(manifest, indent=2)+'\n')
    report = {'audit_version': 1, 'audited_at': datetime.now(timezone.utc).isoformat(),
              'status': 'partial' if errors else 'complete_scan_pending_validation',
              'tables': tables, 'issues': errors, 'production_writes': False,
              'licensing': {'dataset_license_claim': manifest.get('metadata',{}).get('license_name'),
                            'status': 'unresolved', 'publication_allowed': False,
                            'upstream': 'https://github.com/wyattowalsh/nbadb (NBA Stats provenance; code MIT is not a data license)',
                            'review_required': ['dataset version license terms', 'upstream NBA terms', 'attribution', 'commercial derived statistics', 'raw redistribution']},
              'awards_baseline': {'status': 'not_reproduced', 'reason': 'Canonical NBA database and independent awards source not supplied; documented counts are not validation results'}}
    (out/'schema_audit.json').write_text(json.dumps(report, indent=2)+'\n')
    lines = ['# NBA historical source audit', '', f"Status: {report['status']}", '',
             'Source-level observations, not certified analytical coverage. No production writes.', '',
             '| File / table | Grain candidate | Rows | Players | Games | Duplicates |',
             '|---|---|---:|---:|---:|---:|']
    for t in tables:
        lines.append(f"| {t['source']} / {t['table']} | {t['grain_candidate']} | {t['row_count']} | {t['unique_counts']['players']} | {t['unique_counts']['games']} | {t['duplicate_record_count']} |")
    lines += ['', '## Interpretation and blockers', '',
              '- CSV coverage is per file/table, season, league and scope. Do not sum duplicate representations.',
              '- Null means absent or unmeasured, never zero. Bare year season labels require source convention review.',
              '- League unknown is not assumed NBA; ABA/BAA require explicit mapping before integration.',
              '- Player-season rows may contain totals and traded-team splits. They are not career totals.',
              '- No Tier A: game completeness, franchises, individual box-score grain and model inputs need validation.',
              '- Identity: NBA Stats IDs must be crosswalked to existing ESPN person keys; no numeric-ID equality joins.',
              '- Awards baseline has not been reproduced. Sovereign/Consensus need validated award identities; Scoring Crown/Architect/Bastion need season statistics and era qualification rules.',
              '- Conqueror needs individual postseason game impact and the 86.5% sustained-performance gate. Team results cannot substitute.',
              '- Apex/Standard/Complete Player require validated player ratings or two-way impact.',
              '- EAN rarity, era-specific impact and elite-game consistency remain unvalidated; PR #215 remains the scorer.',
              '- Licensing unresolved: metadata claims are evidence, not clearance for commercial use or raw redistribution.',
              '', '## Unreadable or unsupported sources', '', *[f"- {e['source']}: {e['status']} — {e['detail']}" for e in errors], '',
              'Next: review schema and league conventions; select one representation per grain; reproduce awards baseline in an isolated copy; build crosswalk and staging only after review.']
    (out/'historical_audit.md').write_text('\n'.join(lines)+'\n')
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--raw', default='data/raw/nba/kaggle')
    parser.add_argument('--out', default='reports/nba_historical')
    args = parser.parse_args()
    report = audit(args.raw, args.out)
    print(f"Audited {len(report['tables'])} tables; {len(report['issues'])} unresolved file issues.")
    if not report['tables'] or any(e['status']=='audit_failed' for e in report['issues']):
        raise SystemExit(1)


if __name__ == '__main__':
    main()
