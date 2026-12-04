"""How fresh the NBA source is, told apart from how fresh our run was.

WHY THIS EXISTS. On 2026-12-04 the published NBA export said
`generated_at: 2026-12-03T22:25Z` and its newest final was a game played on
2026-12-01. Every scheduled run that week was green. Nothing was broken here:
the SOURCE had stopped. Measured that morning, every 2026-27 release asset at
sportsdataverse-data carried `Last-Modified: Wed, 02 Dec 2026 13:02 GMT`, and
the release's own `timestamp.json` said `2026-12-02 08:03:09 EST`.

That is the failure this module is for. A refresh whose source has not moved
rebuilds an identical archive, passes every gate, stamps a fresh as-of time
over two-day-old results and reports success -- so the one person who could
act on it is the last to know. The run cannot fix a stalled upstream, but it
can refuse to be quiet about it.

WHAT IT DOES NOT DO. It never fails a run by default. Staleness is marked,
never refused -- the rule the basketball export gates follow -- because the
alternative lights a red health light over a working pipeline for something
no commit here can mend, and a red light that nobody can clear is a light
people learn to ignore. `--fail-when-stale` exists for a caller that wants
the opposite, and the workflow does not pass it.

THE TWO AGES ARE DIFFERENT QUESTIONS and both are reported:

- how long since the SOURCE last published (its `timestamp.json`), which is
  upstream's health and nothing to do with us;
- how long since the newest COMPLETED GAME in our archive, which is what a
  reader of the site actually sees.

The second is never fresher than the first, and a nightly run can only ever
be as current as the first. That is worth having in the log next to the
schedule: a run before the source's own build publishes yesterday twice.
"""

import argparse
import json
import re
from datetime import datetime, timedelta, timezone

from . import source as source_module
from . import store as store_module

# One `timestamp.json` is published per RELEASE TAG, beside the season files,
# and it is 40 bytes rather than the 22 MB of a season of plays -- so asking
# all of them costs nothing. These are the tags whose staleness would show on
# the site: the schedule is the games themselves, and the other three are the
# layers a game page and a career page draw.
WATCHED = ('schedule', 'player_box', 'team_box', 'pbp')
TIMESTAMP_NAME = 'timestamp.json'
# Upstream builds once a day, around 13:00 UTC when measured. A day and a half
# is therefore late rather than merely unlucky, and two consecutive misses
# cannot hide under it.
STALE_AFTER_HOURS = 36.0
# `timestamp.json` is written in US Eastern wall time with the zone spelled
# out ("2026-12-02 08:03:09 EST"). %Z will not parse that portably, so the
# offsets are written down. Anything else is reported verbatim and not
# arithmetic -- a timestamp we cannot read is not a timestamp we may guess at.
ZONE_OFFSETS = {'UTC': 0, 'GMT': 0, 'Z': 0, 'EST': -5, 'EDT': -4,
                'CST': -6, 'CDT': -5, 'MST': -7, 'MDT': -6,
                'PST': -8, 'PDT': -7}
STAMP = re.compile(r'^(\d{4}-\d{2}-\d{2})[ T](\d{2}:\d{2}:\d{2})\s*'
                   r'([A-Za-z]{1,4})?$')


def timestamp_url(dataset):
    """The release tag's `timestamp.json`, beside its season files."""
    if dataset not in source_module.DATASETS:
        raise source_module.NbaSourceError(f'Unknown dataset {dataset!r}')
    tag, _stem = source_module.DATASETS[dataset]
    return f'{source_module.RELEASE_ROOT}/{tag}/{TIMESTAMP_NAME}'


def parse_stamp(text):
    """`2026-12-02 08:03:09 EST` as an aware datetime, or None.

    None rather than a guess: a stamp in a zone this does not know is still
    printed, but no age is computed from it.
    """
    if not text:
        return None
    match = STAMP.match(str(text).strip())
    if not match:
        return None
    day, clock, zone = match.groups()
    hours = ZONE_OFFSETS.get((zone or 'UTC').upper())
    if hours is None:
        return None
    moment = datetime.fromisoformat(f'{day}T{clock}')
    return moment.replace(tzinfo=timezone(timedelta(hours=hours)))


def fetch_stamp(dataset, *, opener=None, sleep=None):
    """One dataset's published build time: (text, moment, error).

    A fetch failure is returned, not raised. This whole module is a report;
    a network blip while reading it must not be able to end a refresh that
    has the data in hand.
    """
    try:
        body = source_module.fetch_text(timestamp_url(dataset), opener=opener,
                                        sleep=sleep)
        text = json.loads(body).get('last_updated')
    except Exception as error:                  # noqa: BLE001 - reported
        return None, None, f'{type(error).__name__}: {error}'
    if not text:
        return None, None, 'no last_updated in timestamp.json'
    return str(text), parse_stamp(text), None


def newest_completed_game(connection):
    """The date of the newest game our archive calls completed, or None."""
    row = connection.execute(
        'SELECT max(game_date) AS newest FROM game WHERE completed = 1'
    ).fetchone()
    return (row['newest'] if row and row['newest'] else None)


def hours_since(moment, now):
    return (now - moment).total_seconds() / 3600.0


def measure(connection, *, now=None, stale_after=STALE_AFTER_HOURS,
            datasets=WATCHED, opener=None, sleep=None):
    """What the source says, what we hold, and whether that is late."""
    moment = now or datetime.now(timezone.utc)
    sources = []
    for dataset in datasets:
        text, stamp, error = fetch_stamp(dataset, opener=opener, sleep=sleep)
        age = hours_since(stamp, moment) if stamp is not None else None
        sources.append(dict(dataset=dataset, last_updated=text,
                            age_hours=None if age is None else round(age, 1),
                            stale=None if age is None else age > stale_after,
                            error=error))
    newest = newest_completed_game(connection)
    game_age = None
    if newest:
        played = datetime.fromisoformat(f'{newest}T00:00:00+00:00')
        game_age = round(hours_since(played, moment) / 24.0, 1)
    # UNKNOWN IS NOT FRESH, but it is not stale either: a timestamp we could
    # not read says nothing about upstream, and calling that stale would raise
    # a warning every time GitHub rate-limits one 40-byte file.
    return dict(checked_at=moment.isoformat().replace('+00:00', 'Z'),
                stale_after_hours=stale_after,
                sources=sources,
                stale=[row['dataset'] for row in sources if row['stale']],
                unknown=[row['dataset'] for row in sources
                         if row['stale'] is None],
                newest_completed_game=newest,
                newest_completed_days=game_age)


def render(report):
    """The report as Markdown for the run summary."""
    lines = ['### NBA source freshness', '',
             '| release | source last published | age | verdict |',
             '| --- | --- | --- | --- |']
    for row in report['sources']:
        if row['error']:
            verdict, age = f'not read ({row["error"]})', '--'
        elif row['stale'] is None:
            verdict, age = 'unreadable stamp', '--'
        else:
            verdict = 'LATE' if row['stale'] else 'current'
            age = f'{row["age_hours"]}h'
        lines.append(f'| `{row["dataset"]}` | {row["last_updated"] or "--"} '
                     f'| {age} | {verdict} |')
    newest = report['newest_completed_game'] or 'none'
    days = report['newest_completed_days']
    lines += ['', f'Newest completed game in the archive: **{newest}**'
                  + (f' ({days} days ago)' if days is not None else ''), '']
    if report['stale']:
        lines.append(
            'The source has not published for more than '
            f'{report["stale_after_hours"]:g} hours: '
            + ', '.join(f'`{name}`' for name in report['stale'])
            + '. Nothing here can mend that, and nothing here is wrong: this '
              'run rebuilt the archive from the newest files the source has. '
              'Until it publishes again the site cannot carry last night\'s '
              'games, however often this runs.')
    elif report['unknown']:
        # NOT "publishing on time". An unreadable or unreachable stamp says
        # nothing, and the one situation this report exists to tell apart is
        # a stalled source from a verified-current one: four unreadable
        # stamps under a line reading "on time" is the false reassurance it
        # was written to prevent. Still not a failure -- unknown is not late.
        lines.append(
            'Freshness could NOT be established for '
            + ', '.join(f'`{name}`' for name in report['unknown'])
            + ': the published build time was not readable, so this run '
              'cannot say whether the source is current. Nothing is known to '
              'be late, and nothing here failed.')
    else:
        lines.append('The source is publishing on time; the archive is as '
                     'current as the source is.')
    return '\n'.join(lines)


def main(argv=None):
    parser = argparse.ArgumentParser(
        description='Report how fresh the NBA source is')
    parser.add_argument('--db', default=None)
    parser.add_argument('--stale-after-hours', type=float,
                        default=STALE_AFTER_HOURS)
    parser.add_argument('--fail-when-stale', action='store_true',
                        help='exit non-zero when the source is late; off by '
                             'default, because a stalled source is not a '
                             'failure of this pipeline')
    args = parser.parse_args(argv)
    connection = store_module.connect(args.db)
    report = measure(connection, stale_after=args.stale_after_hours)
    print(render(report))
    published = {row['dataset']: row['last_updated']
                 for row in report['sources']}
    for name in report['stale']:
        # A warning is addressed to a person reading the run, which is the
        # whole point: a green run over a two-day-old archive tells them
        # nothing.
        print(f'::warning title=NBA source is late::{name} last published '
              f'{published[name]}')
    return 1 if (args.fail_when_stale and report['stale']) else 0


if __name__ == '__main__':
    raise SystemExit(main())
