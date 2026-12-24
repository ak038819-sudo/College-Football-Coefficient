"""Collect ESPN's play-by-play for a basketball season, reduce it, store it.

HOW A GAME IS CHOSEN. From the games this database already holds, by the ESPN
event id the provider published for it (`game.espn_event_id`, filled from
CBBD's own `sourceId`). Nothing is discovered by crawling ESPN's schedule, so
this layer can never invent a game that our archive does not have, and can
never disagree with it about who played.

WHAT IS WRITTEN. Reduced rows, into `game_play` and into one gzipped file per
season and month under `data/ncaambb/plays/`, which is what a later run loads
without asking ESPN anything again. The raw summary is never stored: 25 GB of
it across four leagues is what the probe measured, against a repository whose
published payload is already 461 MB of a 1 GB ceiling.

AND ONLY THE PLAYS A MEASURE READS -- shots and scores, with the players
involved -- because the whole feed does not fit (`espn_source.KEEP_RULE` has
the rule and what it costs). The report says how many plays the feed carried,
how many were stored, and WHICH KINDS were dropped, so the saving is never a
percentage with nothing behind it. `--keep everything` stores the lot, for
measuring that choice again.

RESUMABLE, AND IDEMPOTENT. A game that already holds plays is skipped unless
asked for again, and re-collecting a game overwrites its own rows rather than
adding a second copy. So a run that dies halfway is continued by running it
again, and a season can be collected over several days.

A FAULT IS NEVER A GAP. A game whose summary fails to fetch, or whose plays no
longer match the contract in `espn_source`, is counted as a fault and named in
the report, and the run exits non-zero. A season reported as 90% collected
with the rest listed is a measurement; a season silently 90% collected is a
lie about an archive.

AND A GAP IS NEVER A FAULT EITHER. A game ESPN calls final and publishes no
plays for is not a failure of ours and no retry recovers it: measured over
2025-26 (run 48335525693), 25 of 6,300 games, 0.4%. Counting each one as a
fault made a whole-season collection exit red over four tenths of a percent,
which teaches a reader that red means nothing. Those games are counted and
named separately, and only a share of them above TOLERATED_GAP_SHARE -- a
feed that has stopped publishing plays rather than a handful of missing
games -- fails the run.
"""

from __future__ import annotations

import argparse
import gzip
import json
import sys
import time
from pathlib import Path

from . import espn_source
from .identity import season_label
from .store import (connect, espn_event_ids, games_with_plays, record_snapshot,
                    teams_by_espn_id, upsert_plays)

PLAYS_ROOT = Path('data/ncaambb/plays')
# How often the reduced files are written during a run. THE FILES ARE THE
# ARCHIVE, and a run that commits a game to the database but dies before the
# files are written would mark that game as held and never store its plays on
# disk -- so resuming is keyed on the FILES, and they are flushed as the run
# goes rather than once at the end. At worst an interruption costs a refetch
# of the games since the last flush. Found by Codex on PR #275.
FLUSH_EVERY = 25
# Politeness, not a measured requirement: the probe found no rate limiting at
# all, at up to 15 requests a second. A quarter of a second is slow enough
# that this never becomes the reason a free endpoint stops being free.
PAUSE_SECONDS = 0.25
# Above this share of a run's games missing their plays, the feed itself has
# changed rather than a few games being absent, and the run fails. Measured
# at 0.4% over a whole season, so one in forty is twenty times what the feed
# does on a normal day and nothing like a fix we could make.
TOLERATED_GAP_SHARE = 0.025


def month_of(game_key, playing_date):
    """The YYYY-MM a game's plays are filed under."""
    if isinstance(playing_date, str) and len(playing_date) >= 7:
        return playing_date[:7]
    raise ValueError(f'{game_key} has no playing date to file its plays under')


def season_games(connection, season):
    """The games of a season that can be collected, newest last.

    Only games the archive calls finished: a game in progress would store a
    half play-by-play that a later run has no reason to revisit.
    """
    rows = connection.execute(
        'SELECT game_key, espn_event_id, playing_date, status'
        ' FROM game WHERE season = ? AND espn_event_id IS NOT NULL'
        " AND status = 'final' ORDER BY playing_date, game_key", (season,))
    return [dict(row) for row in rows]


def store_path(season, month, root=None):
    base = Path(root) if root is not None else PLAYS_ROOT
    return base / str(season) / f'{month}.json.gz'


def write_month(season, month, games, root=None, *, label=None,
                keep=espn_source.KEEP_RULE):
    """One month's reduced plays, gzipped. Returns the path and its size.

    `keep` is recorded IN the file: a narrowed archive that does not say it
    is narrowed reads, years later, as a season where nobody fouled.
    """
    path = store_path(season, month, root)
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        'season': season,
        'season_label': label if label is not None else season_label(season),
        'month': month,
        'source': 'espn',
        'fields': list(espn_source.PLAY_FIELDS),
        'keep': keep,
        'games': games,
    }
    raw = json.dumps(payload, sort_keys=True, separators=(',', ':')).encode()
    with gzip.open(path, 'wb', compresslevel=9) as handle:
        handle.write(raw)
    return path, path.stat().st_size, len(raw)


def read_month(path):
    with gzip.open(path, 'rb') as handle:
        return json.loads(handle.read())


def games_in_files(season, root=None):
    """The games already in the stored files, which are the real archive.

    Resuming is keyed on these rather than on the database, because the
    database is rebuilt from them: a game held only in the database would be
    skipped by every later run and never reach the archive at all.
    """
    base = (Path(root) if root is not None else PLAYS_ROOT) / str(season)
    if not base.exists():
        return set()
    held = set()
    for path in sorted(base.glob('*.json.gz')):
        held.update(read_month(path).get('games') or {})
    return held


def collect(connection, season, *, limit=None, pause=PAUSE_SECONDS,
            root=None, fetcher=None, sleeper=None, refetch=False,
            snapshot_id=None, log=print, flush_every=FLUSH_EVERY,
            keep=espn_source.KEEP_RULE):
    """Fetch, reduce and store the plays of a season's finished games.

    Returns a report. Every number in it is counted, including the bytes, so
    the cost of collecting the rest of the archive is measured rather than
    projected from one game.
    """
    fetch = fetcher if fetcher is not None else espn_source.get_summary
    sleep = sleeper if sleeper is not None else time.sleep
    games = season_games(connection, season)
    done = set() if refetch else (games_in_files(season, root)
                                  & games_with_plays(connection, season))
    pending = [game for game in games if game['game_key'] not in done]
    if limit is not None:
        pending = pending[:limit]
    team_keys = teams_by_espn_id(connection)

    months, faults, gaps, touched = {}, [], [], set()
    raw_bytes = stored_rows = 0
    counts = {'plays': 0, 'plays_in_feed': 0, 'plays_dropped': 0,
              'with_athlete': 0, 'with_coordinate': 0,
              'placeholder_coordinate': 0, 'scoring': 0, 'shooting': 0,
              'shots_with_coordinate': 0}
    dropped_by_type = {}
    unknown_keys = set()
    for index, game in enumerate(games_in(pending), start=1):
        key, event = game['game_key'], game['espn_event_id']
        try:
            payload, size = fetch(event)
            # The archive selected this game BECAUSE it is final, so the
            # summary has to be a finished one. Trusting the feed's own flag
            # alone let an empty response pass as a game still in progress.
            reduced = espn_source.reduce_summary(payload, event_id=event,
                                                 expect_complete=True,
                                                 keep=keep)
        except espn_source.NoPlaysPublished as exc:
            # A gap, not a fault: ESPN has no plays for this game and never
            # will. Named all the same -- an archive that quietly skips a
            # game is the thing this layer exists not to be.
            gaps.append({'game_key': key, 'event_id': event,
                         'reason': str(exc)})
            log(f'  NO PLAYS {key} (event {event})')
            if pause:
                sleep(pause)
            continue
        except (espn_source.EspnError, espn_source.PlayShapeError) as exc:
            faults.append({'game_key': key, 'event_id': event,
                           'reason': str(exc)})
            log(f'  FAULT {key} (event {event}): {exc}')
            if pause:
                sleep(pause)
            continue
        raw_bytes += size
        unknown_keys.update(reduced['unknown_play_keys'])
        for name in counts:
            counts[name] += reduced['counts'][name]
        for label, number in reduced['counts']['dropped_by_type'].items():
            dropped_by_type[label] = dropped_by_type.get(label, 0) + number
        stored_rows += upsert_plays(connection, key, reduced,
                                    snapshot_id=snapshot_id,
                                    team_keys=team_keys)
        month = month_of(key, game['playing_date'])
        months.setdefault(month, {})[key] = {
            'event_id': reduced['event_id'],
            'plays': reduced['plays'],
            'type_names': reduced['type_names'],
        }
        touched.add(month)
        if flush_every and index % flush_every == 0:
            written = flush(season, months, touched, root, keep=keep)
            log(f'  {index}/{len(pending)} games, {counts["plays"]} plays, '
                f'{sum(file["bytes"] for file in written) / 1e6:.2f} MB kept')
        if pause:
            sleep(pause)

    written = flush(season, months, touched, root, keep=keep)

    accounted = len(done) + len(pending)
    gap_share = len(gaps) / accounted if accounted else 0.0
    return {
        'season': season,
        'keep': keep,
        'games_in_archive': len(games),
        'games_already_held': len(done),
        'games_attempted': len(pending),
        'games_stored': len(pending) - len(faults) - len(gaps),
        'faults': faults,
        'games_without_plays': gaps,
        # THE DENOMINATOR IS THE ARCHIVE, NOT THIS RUN'S WORKLIST. A gap game
        # never gets a file or a database row, so it is pending again on every
        # later run while the games around it are skipped. Measured against
        # the worklist, a season collected once at a tolerated 0.4% comes back
        # as 100% gaps the second time and the run goes red -- precisely the
        # false alarm this rule exists to remove. Found by Codex on PR #279.
        'games_accounted': len(done) + len(pending),
        'gap_share': gap_share,
        'gaps_tolerated': gap_share <= TOLERATED_GAP_SHARE,
        'rows_stored': stored_rows,
        'counts': counts,
        'dropped_by_type': dropped_by_type,
        'raw_bytes_fetched': raw_bytes,
        'files': written,
        'unknown_play_keys': sorted(unknown_keys),
    }


def flush(season, months, touched, root=None, *,
          keep=espn_source.KEEP_RULE):
    """Write the months this run has added to, merging with what is on disk.

    A month already on disk is EXTENDED, never replaced: a second run over a
    later week must not delete the first run's games. Called as the run goes,
    so an interruption cannot leave the database holding games the archive
    does not.
    """
    written = []
    for month in sorted(months):
        if month not in touched:
            continue
        merged = dict(months[month])
        existing = store_path(season, month, root)
        if existing.exists():
            kept = read_month(existing).get('games') or {}
            kept.update(merged)
            merged = kept
        path, on_disk, uncompressed = write_month(season, month, merged,
                                                  root, keep=keep)
        written.append({'month': month, 'path': str(path),
                        'games': len(merged), 'bytes': on_disk,
                        'uncompressed_bytes': uncompressed})
    return written


def games_in(pending):
    """The games to ask for, as given. A seam for tests, and nothing else."""
    return list(pending)


def load(connection, season, *, root=None, snapshot_id=None):
    """Load a season's stored plays into the database, asking ESPN nothing."""
    base = (Path(root) if root is not None else PLAYS_ROOT) / str(season)
    if not base.exists():
        return {'season': season, 'files': 0, 'games': 0, 'rows': 0}
    keys = set(espn_event_ids(connection, season).values())
    team_keys = teams_by_espn_id(connection)
    files = games = rows = 0
    unknown = []
    for path in sorted(base.glob('*.json.gz')):
        payload = read_month(path)
        files += 1
        for game_key, reduced in sorted((payload.get('games') or {}).items()):
            if game_key not in keys:
                # A stored game the archive no longer carries is reported,
                # not written: a play cannot reference a game that is gone.
                unknown.append(game_key)
                continue
            games += 1
            rows += upsert_plays(connection, game_key, reduced,
                                 snapshot_id=snapshot_id, team_keys=team_keys)
    return {'season': season, 'files': files, 'games': games, 'rows': rows,
            'games_not_in_archive': unknown}


def render(report):
    """The report as lines a person reads in a job log."""
    counts = report['counts']
    plays = counts['plays'] or 1
    lines = [
        '',
        f"### ESPN plays, {season_label(report['season'])}",
        '',
        f"{report['games_stored']} of {report['games_attempted']} games "
        f"collected ({report['games_already_held']} were already held, "
        f"{report['games_in_archive']} finished games in the archive).",
        '',
        f"**{counts['plays']} plays stored**, {counts['with_athlete']} "
        f"naming a "
        f"player ({100 * counts['with_athlete'] / plays:.1f}%), "
        f"{counts['scoring']} scoring, {counts['shooting']} shots.",
        '',
        f"{counts['shots_with_coordinate']} of {counts['shooting']} shots "
        'carry a location '
        f"({100 * counts['shots_with_coordinate'] / max(counts['shooting'], 1):.1f}%); "
        f"{counts['with_coordinate']} plays in all have one, and "
        f"{counts['placeholder_coordinate']} carried ESPN's placeholder "
        'instead, which is stored as no location rather than as a point far '
        'off the court.',
        '',
    ]
    if report.get('keep') != espn_source.KEEP_EVERYTHING:
        seen = counts.get('plays_in_feed') or 0
        gone = counts.get('plays_dropped') or 0
        lines += [
            f'The feed carried {seen} plays and {gone} were dropped '
            f'({100 * gone / max(seen, 1):.1f}%): only a play that scored or '
            'was a shot is stored. The box scores this archive already holds '
            'still count the rest, so what is lost is when in the game they '
            'happened, not that they did.',
            '',
        ]
        if report.get('dropped_by_type'):
            lines += ['| dropped kind | plays |', '| --- | --- |']
            lines += [f'| {label} | {number} |' for label, number
                      in sorted(report['dropped_by_type'].items(),
                                key=lambda pair: (-pair[1], pair[0]))]
            lines.append('')
    if report['games_stored']:
        stored = sum(file['bytes'] for file in report['files'])
        lines += [
            f"Fetched {report['raw_bytes_fetched'] / 1e6:.1f} MB of summaries "
            f"and kept {stored / 1e6:.2f} MB gzipped "
            f"({report['raw_bytes_fetched'] / max(stored, 1):.0f}x smaller), "
            f"{report['rows_stored']} rows in the database.",
            '',
        ]
    if report['files']:
        lines += ['| month | games | bytes |', '| --- | --- | --- |']
        lines += [f"| {file['month']} | {file['games']} | {file['bytes']} |"
                  for file in report['files']]
        lines.append('')
    if report['unknown_play_keys']:
        lines += ['**The feed carried fields this reduction has never seen:** '
                  + ', '.join(f'`{key}`' for key
                              in report['unknown_play_keys'])
                  + '. Nothing was dropped silently -- read them before the '
                  'next collection.', '']
    gaps = report.get('games_without_plays') or []
    if gaps:
        share = 100 * report.get('gap_share', 0.0)
        lines += [
            (f'**{len(gaps)} games are a GAP IN THE FEED** ({share:.1f}% '
             f"of the {report.get('games_accounted', 0)} games this archive "
             'accounts for): ESPN calls them final and publishes no plays '
             'for them, so no retry recovers them. '
             + ('That is within what the feed does on a normal day, so the '
                'run is not failed for it.'
                if report.get('gaps_tolerated', True) else
                '**That is far more than the feed normally misses, so the '
                'run is failed: something has changed at their end.**')),
            '',
        ]
        lines += [f"- `{gap['game_key']}` (event {gap['event_id']})"
                  for gap in gaps[:25]]
        if len(gaps) > 25:
            lines.append(f'- ...and {len(gaps) - 25} more, all in the '
                         'report.')
        lines.append('')
    if report['faults']:
        lines += [f"**{len(report['faults'])} games could not be collected, "
                  'and are a fault rather than a gap:**', '']
        lines += [f"- `{fault['game_key']}` (event {fault['event_id']}): "
                  f"{fault['reason']}" for fault in report['faults'][:25]]
        if len(report['faults']) > 25:
            lines.append(f"- ...and {len(report['faults']) - 25} more.")
        lines.append('')
    return '\n'.join(lines)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--season', type=int, required=True,
                        help='Ending year: 2027 is the 2026-27 season.')
    parser.add_argument('--limit', type=int, default=None,
                        help='At most this many games, for a measured slice.')
    parser.add_argument('--pause', type=float, default=PAUSE_SECONDS)
    parser.add_argument('--root', default=None,
                        help='Where the reduced files go. Default '
                             'data/ncaambb/plays.')
    parser.add_argument('--db', default=None)
    parser.add_argument('--keep', choices=espn_source.KEEP_CHOICES,
                        default=espn_source.KEEP_RULE,
                        help='"measured" (default) stores only plays that '
                             'scored or shot; "everything" stores the lot.')
    parser.add_argument('--refetch', action='store_true',
                        help='Collect games that already hold plays.')
    parser.add_argument('--load-only', action='store_true',
                        help='Load what is already on disk; ask ESPN nothing.')
    parser.add_argument('--report', default=None,
                        help='Write the report as JSON here too.')
    args = parser.parse_args(argv)

    connection = connect(args.db)
    if args.load_only:
        loaded = load(connection, args.season, root=args.root)
        print(f"Loaded {loaded['rows']} plays for {loaded['games']} games "
              f"from {loaded['files']} files.")
        if loaded.get('games_not_in_archive'):
            print(f"::warning::{len(loaded['games_not_in_archive'])} stored "
                  'games are not in the archive and were not loaded')
        return 0

    snapshot_id = record_snapshot(
        connection, 'espn_plays',
        time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime()),
        season=args.season, notes='ESPN play-by-play collection')
    report = collect(connection, args.season, limit=args.limit,
                     pause=args.pause, root=args.root, refetch=args.refetch,
                     snapshot_id=snapshot_id, keep=args.keep)
    text = render(report)
    print(text)
    if args.report:
        path = Path(args.report)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(report, indent=2, sort_keys=True))
    if report['faults']:
        print(f"::error::{len(report['faults'])} games could not be "
              'collected; the season is incomplete and says so')
        return 1
    gaps = report.get('games_without_plays') or []
    if gaps and not report.get('gaps_tolerated', True):
        print(f'::error::{len(gaps)} of the games asked for '
              f"({100 * report['gap_share']:.1f}%) have no plays in the "
              'feed at all; that is far more than normal and wants looking '
              'at before this archive is trusted')
        return 1
    if gaps:
        print(f'::warning::{len(gaps)} games have no plays in the feed '
              f"({100 * report['gap_share']:.1f}%); they are named in the "
              'report and are a gap at ESPN, not a failure here')
    return 0


if __name__ == '__main__':
    sys.exit(main())
