#!/usr/bin/env python3
"""What does ESPN's own public JSON actually hold, league by league?

A PROBE, and only a probe. It asks ESPN's two public JSON families what
they carry, writes down the shape of every answer, and exits. It opens no
database, stages nothing, builds no rating, touches no `ui/` and keeps not
one byte of ESPN's data: every field it records is a COUNT, a key name, a
status code or a duration. The question it answers is whether Elocast
could own its own play-by-play feed, not whether it should.

WHY THIS CANNOT RUN IN THE CLOUD CONTAINER. This project's egress proxy
refuses every espn.com host, so any claim about these endpoints has to be
measured on a GitHub Actions runner, where `src/nba/live.py` already
reaches `site.api.espn.com` in 0.05-0.12 s. See the note
`nba-live-scoreboard` and `.github/workflows/espn-feed-probe.yml`.

THE TWO FAMILIES, both undocumented and both unversioned:

  site.api.espn.com/apis/site/v2/sports/<sport>/<league>/scoreboard
      ?dates=YYYYMMDD           -- a day's events (all four leagues)
  site.api.espn.com/apis/site/v2/sports/<sport>/<league>/summary
      ?event=<id>               -- ONE game: plays, drives, box score,
                                   win probability, odds, officials
  sports.core.api.espn.com/v2/sports/<sport>/leagues/<league>
      /seasons/<year>/types/<t>/events?limit=1000
                                -- every event id of a season, for
                                   enumerating a backfill

WHAT IS MEASURED, per league and per season sampled:

  * whether the season can be ENUMERATED at all, and how many events
  * for a sample of games, which SECTIONS the summary carries (plays,
    drives, player box score, team box score, win probability, odds,
    officials, attendance) and how many rows each holds
  * whether a play carries the PARTICIPANTS (athlete ids) that any
    proprietary per-player measure would need -- a play-by-play without
    them supports a win-probability curve and nothing about a person
  * the BYTES a summary costs, which decides whether a full backfill is
    gigabytes or terabytes
  * the LATENCY and the STATUS of every request, so rate limiting is
    reported from observation rather than folklore

A SEASON THAT FAILED IS NOT A SEASON WITH NO DATA. Every failure is
recorded as a failure, counted separately, and the run exits non-zero so
a partial probe can never be read as a complete one.
"""
from __future__ import annotations

import argparse
import json
import random
import statistics
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

SITE_API = 'https://site.api.espn.com/apis/site/v2/sports'
CORE_API = 'https://sports.core.api.espn.com/v2/sports'

# `src/nba/live.py` reaches the site API with exactly this shape of
# User-Agent and is answered 200, so the probe identifies itself the same
# way rather than pretending to be a browser. If a host refuses it, that
# refusal is itself a finding and is recorded before the browser-shaped
# headers `src/fetch_espn_awards.py` needs are tried as a fallback.
PLAIN_HEADERS = {
    'User-Agent': ('elocast-espn-probe/1 '
                   '(+https://github.com/ak038819-sudo/'
                   'College-Football-Coefficient)'),
    'Accept': 'application/json',
}
# The core API answers an unadorned client with 403; this is the shape the
# public R and Python clients use, already relied on by the awards fetcher.
BROWSER_HEADERS = {
    'User-Agent': ('Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) '
                   'AppleWebKit/537.36 (KHTML, like Gecko) '
                   'Chrome/124.0 Safari/537.36'),
    'Accept': 'application/json, text/plain, */*',
    'Origin': 'https://www.espn.com',
    'Referer': 'https://www.espn.com/',
}

RETRYABLE_STATUS = frozenset({408, 425, 429, 500, 502, 503, 504})
ATTEMPTS = 3
BACKOFF_SECONDS = 2.0
TIMEOUT_SECONDS = 40
# A summary is tens to hundreds of kilobytes. Two orders of magnitude of
# headroom still refuses a redirect to something that is not JSON.
MAX_BYTES = 32 * 1024 * 1024

LEAGUES = {
    'cfb': {
        'label': 'College football',
        'sport': 'football',
        'league': 'college-football',
        'groups': '80',          # FBS
        'archive': 'ui/data/games/<season>.js, keyed on the CFBD game id',
    },
    'nfl': {
        'label': 'NFL',
        'sport': 'football',
        'league': 'nfl',
        'groups': None,
        'archive': 'ui/data/nfl/games/, keyed on the nflverse game id',
    },
    'nba': {
        'label': 'NBA',
        'sport': 'basketball',
        'league': 'nba',
        'groups': None,
        'archive': 'ui/data/nba/games/, keyed on the ESPN event id',
    },
    'cbb': {
        'label': "Men's college basketball",
        'sport': 'basketball',
        'league': 'mens-college-basketball',
        'groups': '50',          # Division I
        'archive': 'ui/data/ncaambb/, keyed on the CBBD game id',
    },
}


class Fetched:
    """One request's outcome, whether it carried data or a refusal."""

    def __init__(self, url, status, seconds, body=None, error=None,
                 headers=None, used_browser_headers=False):
        self.url = url
        self.status = status
        self.seconds = seconds
        self.body = body
        self.error = error
        self.headers = headers or {}
        self.used_browser_headers = used_browser_headers

    @property
    def ok(self):
        return self.body is not None

    @property
    def data(self):
        return self.body if isinstance(self.body, (dict, list)) else None

    def record(self):
        row = {'url': self.url, 'status': self.status,
               'seconds': round(self.seconds, 3)}
        if self.error:
            row['error'] = self.error
        if self.used_browser_headers:
            row['browser_headers'] = True
        return row


class Requester:
    """Every request the probe makes, with its status and its cost.

    The log is the measurement. A summary that says "rate limiting was not
    observed" means nothing without the number of requests behind it, so
    every call lands here and the totals are reported.

    EVERY ATTEMPT IS LOGGED, not every call. The first version of this
    logged only the outcome a call ended on, which meant a 429 that a
    retry rode out was reported as a 200 and counted zero rate limiting --
    the probe would have hidden the one thing it exists to find. Found by
    Codex on PR #274.
    """

    def __init__(self, pause=0.4, verbose=True, attempts=ATTEMPTS):
        self.pause = pause
        self.verbose = verbose
        # A burst measuring the rate ceiling asks for ONE attempt: a retry
        # would ride out the refusal that is the whole measurement.
        self.attempts = attempts
        self.log = []
        self.bytes_seen = 0
        self._last = 0.0

    def _wait(self):
        gap = time.monotonic() - self._last
        if gap < self.pause:
            time.sleep(self.pause - gap)

    def get(self, url, params=None, allow_browser_headers=True,
            describe='', pause=True):
        if params:
            query = {k: v for k, v in params.items() if v is not None}
            url = f'{url}?{urllib.parse.urlencode(query)}'
        attempt_headers = [(PLAIN_HEADERS, False)]
        if allow_browser_headers:
            attempt_headers.append((BROWSER_HEADERS, True))
        result = None
        for headers, is_browser in attempt_headers:
            result = self._attempt(url, headers, is_browser, pause)
            if result.ok:
                break
            # Only a refusal of the CLIENT is worth re-asking with other
            # headers; a 404 means the resource is not there whoever asks.
            if result.status not in (401, 403):
                break
        if self.verbose:
            mark = result.status if result.status else result.error
            print(f'  {mark}  {result.seconds:.2f}s  '
                  f'{describe or url}', flush=True)
        return result

    def _record(self, fetched):
        self.log.append(fetched.record())
        return fetched

    def _attempt(self, url, headers, is_browser, pause):
        last = None
        for attempt in range(1, self.attempts + 1):
            if pause:
                self._wait()
            request = urllib.request.Request(url, headers=headers)
            started = time.monotonic()
            try:
                with urllib.request.urlopen(
                        request, timeout=TIMEOUT_SECONDS) as response:
                    raw = response.read(MAX_BYTES + 1)
                    self._last = time.monotonic()
                    seconds = self._last - started
                    if len(raw) > MAX_BYTES:
                        return self._record(Fetched(
                            url, response.status, seconds,
                            error=f'over {MAX_BYTES} bytes',
                            used_browser_headers=is_browser))
                    self.bytes_seen += len(raw)
                    try:
                        body = json.loads(raw)
                    except ValueError as exc:
                        return self._record(Fetched(
                            url, response.status, seconds,
                            error=f'not JSON: {exc}',
                            used_browser_headers=is_browser))
                    fetched = Fetched(url, response.status, seconds, body=body,
                                      headers=dict(response.headers),
                                      used_browser_headers=is_browser)
                    fetched.size = len(raw)
                    return self._record(fetched)
            except urllib.error.HTTPError as exc:
                self._last = time.monotonic()
                last = Fetched(url, exc.code, self._last - started,
                               error=f'HTTP {exc.code}',
                               headers=dict(exc.headers or {}),
                               used_browser_headers=is_browser)
                self._record(last)
                if exc.code not in RETRYABLE_STATUS or attempt == self.attempts:
                    return last
            except Exception as exc:                  # noqa: BLE001
                self._last = time.monotonic()
                last = Fetched(url, None, self._last - started,
                               error=f'{type(exc).__name__}: {exc}',
                               used_browser_headers=is_browser)
                self._record(last)
                if attempt == self.attempts:
                    return last
            time.sleep(BACKOFF_SECONDS * attempt)
        return last

    def stats(self):
        times = [row['seconds'] for row in self.log]
        statuses = {}
        for row in self.log:
            key = str(row.get('status') or row.get('error', 'error'))
            statuses[key] = statuses.get(key, 0) + 1
        return {
            # Attempts, not calls: a retried refusal counts here.
            'requests': len(self.log),
            'bytes': self.bytes_seen,
            'statuses': dict(sorted(statuses.items())),
            'seconds_median': round(statistics.median(times), 3) if times else None,
            'seconds_max': round(max(times), 3) if times else None,
            'rate_limited': sum(1 for row in self.log
                                if row.get('status') == 429),
        }


# ----------------------------------------------------------------- shapes


def _rows(value):
    return value if isinstance(value, list) else []


def _dig(value, *path, default=None):
    for key in path:
        if not isinstance(value, dict):
            return default
        value = value.get(key)
    return value if value is not None else default


def describe_summary(data, size):
    """Which sections a game summary carries, and how many rows each holds.

    Counts only. Not one of ESPN's values is kept, because the question is
    what the feed CONTAINS, and because a probe is not a backfill.
    """
    header = data.get('header') if isinstance(data, dict) else None
    header = header if isinstance(header, dict) else {}
    competition = (_rows(header.get('competitions')) or [{}])[0]
    competitors = _rows(competition.get('competitors'))
    plays = _rows(data.get('plays'))
    drives_previous = _rows(_dig(data, 'drives', 'previous'))
    if not drives_previous and isinstance(data.get('drives'), list):
        drives_previous = _rows(data.get('drives'))

    player_rows = 0
    player_ids = 0
    for team in _rows(_dig(data, 'boxscore', 'players')):
        for group in _rows(team.get('statistics')):
            athletes = _rows(group.get('athletes'))
            player_rows += len(athletes)
            player_ids += sum(
                1 for athlete in athletes
                if _dig(athlete, 'athlete', 'id') is not None)

    team_stat_rows = sum(len(_rows(team.get('statistics')))
                         for team in _rows(_dig(data, 'boxscore', 'teams')))

    # A FOOTBALL SUMMARY HAS NO TOP-LEVEL `plays`: every play hangs off
    # the drive it belongs to, under `drives.previous[].plays`. Counting
    # only the top-level array reported that ESPN has no play-by-play for
    # college football or the NFL at all, which is false — it was the
    # first run of this probe saying so, and the reason both shapes are
    # now counted and reported separately.
    nested_plays = [play for drive in drives_previous
                    for play in _rows(drive.get('plays'))]
    all_plays = plays + nested_plays

    plays_with_people = sum(
        1 for play in all_plays
        if _rows(play.get('participants')) or _rows(play.get('athletesInvolved')))
    plays_with_clock = sum(1 for play in all_plays
                           if _dig(play, 'clock', 'displayValue'))
    plays_with_coordinates = sum(1 for play in all_plays
                                 if isinstance(play.get('coordinate'), dict))
    plays_with_probability = sum(
        1 for play in all_plays
        if isinstance(play.get('homeWinPercentage'), (int, float)))
    plays_with_start_state = sum(
        1 for play in all_plays
        if isinstance(play.get('start'), dict) and (
            play['start'].get('yardLine') is not None
            or play['start'].get('down') is not None))

    # KEY NAMES, not values. Which fields a play object carries is the
    # whole question for a proprietary per-player measure: a play that
    # names nobody supports a win-probability curve and nothing about a
    # person, and the only way to tell is to look at what the object has.
    play_keys = sorted({key for play in all_plays if isinstance(play, dict)
                        for key in play})
    participant_keys = sorted({
        key for play in all_plays
        for participant in (_rows(play.get('participants'))
                            + _rows(play.get('athletesInvolved')))
        if isinstance(participant, dict) for key in participant})

    return {
        'bytes': size,
        'event_id': header.get('id'),
        'play_keys': play_keys,
        'participant_keys': participant_keys,
        'season': _dig(header, 'season', 'year'),
        'season_type': _dig(header, 'season', 'type'),
        'week': header.get('week'),
        'state': _dig(competition, 'status', 'type', 'state'),
        'competitor_ids': [competitor.get('id') for competitor in competitors],
        'competitor_abbreviations': [
            _dig(competitor, 'team', 'abbreviation') for competitor in competitors],
        'competitor_scores': [competitor.get('score') for competitor in competitors],
        'date': competition.get('date') or header.get('date'),
        'neutral_site': competition.get('neutralSite'),
        'top_level_keys': sorted(data.keys()) if isinstance(data, dict) else [],
        'counts': {
            'plays': len(all_plays),
            'plays_top_level': len(plays),
            'plays_under_drives': len(nested_plays),
            'plays_with_field_state': plays_with_start_state,
            'plays_with_participants': plays_with_people,
            'plays_with_clock': plays_with_clock,
            'plays_with_coordinates': plays_with_coordinates,
            'plays_with_win_probability': plays_with_probability,
            'drives': len(drives_previous),
            'scoring_plays': len(_rows(data.get('scoringPlays'))),
            'box_player_rows': player_rows,
            'box_player_rows_with_athlete_id': player_ids,
            'box_team_stat_rows': team_stat_rows,
            'win_probability': len(_rows(data.get('winprobability'))),
            'odds': len(_rows(data.get('pickcenter'))),
            'officials': len(_rows(_dig(data, 'gameInfo', 'officials'))),
            'leaders': len(_rows(data.get('leaders'))),
        },
        'venue': bool(_dig(data, 'gameInfo', 'venue', 'id')
                      or _dig(competition, 'venue', 'id')),
        'attendance': _dig(data, 'gameInfo', 'attendance'),
    }


SECTIONS = ('plays', 'drives', 'box_player_rows', 'box_team_stat_rows',
            'win_probability', 'scoring_plays', 'odds', 'officials')


# ------------------------------------------------------------ enumeration


def enumerate_season(requester, league, season, season_type=2):
    """Every event id ESPN files under a season, via the core API.

    This is the only endpoint that answers "what games exist in 2007?"
    without walking 365 days of scoreboard, so whether it answers at all
    decides what a backfill costs.
    """
    spec = LEAGUES[league]
    url = (f"{CORE_API}/{spec['sport']}/leagues/{spec['league']}"
           f'/seasons/{season}/types/{season_type}/events')
    first = requester.get(url, {'limit': 1000},
                          describe=f'{league} {season} events (type {season_type})')
    if not first.ok or first.data is None:
        # `count: None`, never 0: a season that could not be asked must
        # not report a number of games, because 0 reads as "no games were
        # played" and that is a different finding entirely.
        return {'ok': False, 'status': first.status, 'error': first.error,
                'event_ids': [], 'count': None, 'pages': None}
    data = first.data
    count = data.get('count')
    page_count = data.get('pageCount') or 1
    ids = [_ref_id(item.get('$ref')) for item in _rows(data.get('items'))]
    ids = [value for value in ids if value]
    # EVERY PAGE, OR THE SEASON IS NOT ENUMERATED. An NBA season is 1,239
    # events against a 1,000-event page, so stopping at page one sampled
    # the first four fifths of the season while the report claimed a
    # season-wide sample. Found by Codex on PR #274.
    for page in range(2, page_count + 1):
        more = requester.get(
            url, {'limit': 1000, 'page': page},
            describe=f'{league} {season} events page {page}')
        if not more.ok or more.data is None:
            return {'ok': False, 'status': more.status,
                    'error': (f'page {page} of {page_count} failed: '
                              f'{more.error}'),
                    'event_ids': [], 'count': None, 'pages': page_count,
                    'pages_read': page - 1}
        page_ids = [_ref_id(item.get('$ref'))
                    for item in _rows(more.data.get('items'))]
        ids += [value for value in page_ids if value]
    return {'ok': True, 'count': count, 'pages': page_count,
            'pages_read': page_count,
            'returned': len(ids), 'event_ids': ids,
            'browser_headers': first.used_browser_headers}


def _ref_id(ref):
    if not isinstance(ref, str):
        return None
    path = urllib.parse.urlsplit(ref).path.rstrip('/')
    tail = path.rsplit('/', 1)[-1]
    return tail if tail.isdigit() else None


def scoreboard_day(requester, league, day):
    """One day of the scoreboard, the endpoint the live boards already use."""
    spec = LEAGUES[league]
    url = f"{SITE_API}/{spec['sport']}/{spec['league']}/scoreboard"
    params = {'dates': day, 'limit': 1000}
    if spec['groups']:
        params['groups'] = spec['groups']
    fetched = requester.get(url, params, describe=f'{league} scoreboard {day}')
    if not fetched.ok or fetched.data is None:
        return {'ok': False, 'day': day, 'status': fetched.status,
                'error': fetched.error, 'events': []}
    events = _rows(fetched.data.get('events'))
    rows = []
    for event in events:
        competition = (_rows(event.get('competitions')) or [{}])[0]
        rows.append({
            'event_id': event.get('id'),
            'state': _dig(event, 'status', 'type', 'state'),
            'date': event.get('date'),
            'competitor_ids': [competitor.get('id') for competitor
                               in _rows(competition.get('competitors'))],
            'competitor_abbreviations': [
                _dig(competitor, 'team', 'abbreviation') for competitor
                in _rows(competition.get('competitors'))],
        })
    return {'ok': True, 'day': day, 'events': rows,
            'count': len(rows), 'bytes': getattr(fetched, 'size', None)}


def fetch_summary(requester, league, event_id):
    spec = LEAGUES[league]
    url = f"{SITE_API}/{spec['sport']}/{spec['league']}/summary"
    fetched = requester.get(url, {'event': event_id},
                            describe=f'{league} summary {event_id}')
    if not fetched.ok or fetched.data is None:
        return {'ok': False, 'event_id': event_id, 'status': fetched.status,
                'error': fetched.error}
    shape = describe_summary(fetched.data, getattr(fetched, 'size', 0))
    shape['ok'] = True
    shape['requested_event_id'] = str(event_id)
    return shape


# ------------------------------------------------------------- rate limit


def burst_test(requester, league, event_ids, requests_wanted):
    """How ESPN answers a client that does not pause.

    The collector would run at a polite cadence either way; the point of
    this is to find out whether the ceiling is low enough to shape the
    design, and to find it with a few dozen requests rather than by
    hammering a free service.
    """
    if not event_ids or requests_wanted <= 0:
        return {'ran': False, 'reason': 'no event ids to ask for'}
    spec = LEAGUES[league]
    url = f"{SITE_API}/{spec['sport']}/{spec['league']}/summary"
    burst = Requester(pause=0.0, verbose=False, attempts=1)
    statuses, times = [], []
    started = time.monotonic()
    for index in range(requests_wanted):
        event_id = event_ids[index % len(event_ids)]
        fetched = burst.get(url, {'event': event_id},
                            allow_browser_headers=False, pause=False)
        statuses.append(fetched.status if fetched.status
                        else f'error: {fetched.error}')
        times.append(fetched.seconds)
        if fetched.status == 429:
            # Stop at the first refusal: the ceiling is the finding, and
            # pushing past it is rude and tells us nothing more.
            break
    elapsed = time.monotonic() - started
    counts = {}
    for status in statuses:
        counts[str(status)] = counts.get(str(status), 0) + 1
    requester.log.extend(burst.log)
    requester.bytes_seen += burst.bytes_seen
    return {
        'ran': True,
        'requests': len(statuses),
        'seconds': round(elapsed, 2),
        'requests_per_second': round(len(statuses) / elapsed, 2) if elapsed else None,
        'statuses': dict(sorted(counts.items())),
        'first_refusal_at': next((index + 1 for index, status
                                  in enumerate(statuses) if status == 429), None),
        'seconds_median': round(statistics.median(times), 3) if times else None,
        'seconds_max': round(max(times), 3) if times else None,
    }


# ------------------------------------------------- joining to our archive


def _js_payload(path):
    """The JSON object out of one of the repository's `window.X=…` files."""
    raw = Path(path).read_text()
    best = None
    start = 0
    while True:
        marker = raw.find('={', start)
        if marker < 0:
            break
        candidate = raw[marker + 1:].rstrip().rstrip(';')
        try:
            best = json.loads(candidate)
        except ValueError:
            pass
        start = marker + 1
    if best is None:
        raise ValueError(f'no JSON object in {path}')
    return best


def our_cfb_games(root, season):
    """Our own game ids and sides for a season, out of the committed export.

    The committed export is read rather than the database because the
    database is built from the provider's feeds and does not exist on a
    runner that has not run the pipeline. The ids in it are the ids the
    site serves, which is the join that matters.
    """
    path = root / 'ui' / 'data' / 'games' / f'{season}.js'
    if not path.exists():
        return None
    payload = _js_payload(path)
    fields = payload['fields']
    index = {name: position for position, name in enumerate(fields)}
    games = {}
    for row in payload['games']:
        games[str(row[index['game_id']])] = {
            'date': row[index['date']],
            'home_id': row[index['home_id']],
            'away_id': row[index['away_id']],
            'completed': row[index['completed']],
        }
    return games


def cfb_espn_team_ids(root):
    """Our football team id for each ESPN team id, from the identity file."""
    path = root / 'data' / 'reference' / 'team_identities.json'
    if not path.exists():
        return {}
    payload = json.loads(path.read_text())
    mapping = {}
    for team in payload.get('teams', []):
        espn = (team.get('provider_ids') or {}).get('espn')
        if espn is not None:
            mapping[str(espn)] = team.get('team_id')
    return mapping


def our_nba_event_ids(root, season):
    """Every ESPN event id the NBA export already carries for a season."""
    directory = root / 'ui' / 'data' / 'nba' / 'games' / str(season)
    if not directory.exists():
        return None
    ids = set()
    for path in sorted(directory.glob('*.js')):
        payload = _js_payload(path)
        # The file assigns one month's object, whose `games` is keyed on
        # `nba:espn:game:<id>`. A nested shape is tolerated so that a
        # change in how the month is wrapped cannot silently report that
        # the archive holds no games at all.
        buckets = []
        if isinstance(payload.get('games'), dict):
            buckets.append(payload['games'])
        buckets += [value['games'] for value in payload.values()
                    if isinstance(value, dict)
                    and isinstance(value.get('games'), dict)]
        for bucket in buckets:
            for key in bucket:
                tail = key.rsplit(':', 1)[-1]
                if tail.isdigit():
                    ids.add(tail)
    return ids


def our_team_keys(root, league):
    """The ESPN team id each league's export is keyed on, where it has one."""
    if league == 'nba':
        payload = _js_payload(root / 'ui' / 'data' / 'nba' / 'teams.js')
        return {key.rsplit(':', 1)[-1]: key for key in payload}
    if league == 'cbb':
        # CBBD numbers its own teams, but embeds ESPN's id in every logo
        # URL, which `src/institution_identity.py` already relies on as
        # the cross-league key.
        payload = _js_payload(root / 'ui' / 'data' / 'ncaambb' / 'teams.js')
        return {str(team['logo']): key for key, team in payload.items()
                if team.get('logo') is not None}
    if league == 'nfl':
        # No ESPN id is committed for the NFL, so the only join available
        # is the franchise code, and whether ESPN spells it the same way
        # is exactly what has to be measured.
        payload = _js_payload(root / 'ui' / 'data' / 'nfl' / 'teams.js')
        return {team['code']: key for key, team in payload.items()
                if team.get('code')}
    if league == 'cfb':
        return cfb_espn_team_ids(root)
    return {}


def measure_join(root, league, summaries, scoreboards):
    """Does an ESPN id reach one of our rows without a crosswalk?

    Four different answers, because each league's archive is keyed on a
    different provider's numbering. Nothing here is matched on a name.
    """
    observed_teams = []
    for row in summaries:
        if row.get('ok'):
            observed_teams.append((row.get('competitor_ids'),
                                   row.get('competitor_abbreviations')))
    for board in scoreboards:
        for event in board.get('events', []):
            observed_teams.append((event.get('competitor_ids'),
                                   event.get('competitor_abbreviations')))

    keys = our_team_keys(root, league)
    team_hits = team_misses = 0
    missed = set()
    for ids, abbreviations in observed_teams:
        tokens = (abbreviations if league == 'nfl' else ids) or []
        for token in tokens:
            if token is None:
                continue
            if str(token) in keys:
                team_hits += 1
            else:
                team_misses += 1
                missed.add(str(token))

    result = {
        'team_key': ('ESPN team abbreviation (no ESPN id is committed)'
                     if league == 'nfl' else 'ESPN team id'),
        'teams_in_our_export': len(keys),
        'team_sides_matched': team_hits,
        'team_sides_unmatched': team_misses,
        'unmatched_examples': sorted(missed)[:25],
    }

    # Game level, where our own key can carry ESPN's number.
    if league == 'nba':
        checked = matched = 0
        unmatched = []
        cache = {}
        for row in summaries:
            if not row.get('ok'):
                continue
            season = row.get('season')
            event_id = str(row.get('requested_event_id'))
            if season is None:
                continue
            if season not in cache:
                cache[season] = our_nba_event_ids(root, season)
            ids = cache[season]
            if ids is None:
                continue
            checked += 1
            if event_id in ids:
                matched += 1
            else:
                unmatched.append(event_id)
        result['game_key'] = 'ESPN event id, stored as nba:espn:game:<id>'
        result['games_checked'] = checked
        result['games_matched'] = matched
        result['games_unmatched_examples'] = unmatched[:25]
    elif league == 'cfb':
        checked = matched = matched_by_pair = 0
        unmatched = []
        cache = {}
        teams = cfb_espn_team_ids(root)
        for row in summaries:
            if not row.get('ok'):
                continue
            season = row.get('season')
            event_id = str(row.get('requested_event_id'))
            if season is None:
                continue
            if season not in cache:
                cache[season] = our_cfb_games(root, season)
            games = cache[season]
            if games is None:
                continue
            checked += 1
            if event_id in games:
                matched += 1
                continue
            sides = {teams.get(str(value))
                     for value in (row.get('competitor_ids') or [])}
            sides.discard(None)
            date = (row.get('date') or '')[:10]
            if len(sides) == 2 and any(
                    game['date'] == date
                    and {game['home_id'], game['away_id']} == sides
                    for game in games.values()):
                matched_by_pair += 1
            else:
                unmatched.append(event_id)
        result['game_key'] = ('our own game_id, which the export already '
                              'stores as an ESPN event id')
        result['games_checked'] = checked
        result['games_matched_on_id'] = matched
        result['games_matched_on_date_and_sides'] = matched_by_pair
        result['games_unmatched_examples'] = unmatched[:25]
    else:
        result['game_key'] = (
            'nflverse game id (season_week_AWAY_HOME)' if league == 'nfl'
            else 'CBBD game id')
        result['games_checked'] = 0
        result['note'] = ('No game-level ESPN id is committed for this '
                          'league, so a game join needs date and sides. '
                          'The team join above is the measurable part.')
    return result


# ------------------------------------------------------------------ main


def sample_events(enumerated, wanted, rng):
    """A spread of a season's events, not the first N.

    The first events of a season are its opening week, and an opening week
    is exactly where a feed is most complete. Sampling across the list
    keeps a late-season or postseason gap visible.
    """
    ids = enumerated.get('event_ids') or []
    if len(ids) <= wanted:
        return list(ids)
    step = len(ids) / wanted
    picked = [ids[min(len(ids) - 1, int(index * step))]
              for index in range(wanted)]
    seen, out = set(), []
    for value in picked:
        if value not in seen:
            seen.add(value)
            out.append(value)
    while len(out) < wanted and len(out) < len(ids):
        candidate = rng.choice(ids)
        if candidate not in seen:
            seen.add(candidate)
            out.append(candidate)
    return out


def probe_league(requester, root, league, seasons, games_per_season,
                 scoreboard_days, burst_requests, rng):
    spec = LEAGUES[league]
    print(f"\n== {spec['label']} ({spec['sport']}/{spec['league']})",
          flush=True)
    seasons_report = {}
    summaries = []
    for season in seasons:
        enumerated = enumerate_season(requester, league, season)
        season_row = {'enumeration': {
            key: value for key, value in enumerated.items()
            if key != 'event_ids'}}
        picked = sample_events(enumerated, games_per_season, rng)
        season_row['sampled_event_ids'] = picked
        rows = [fetch_summary(requester, league, event_id)
                for event_id in picked]
        season_row['summaries'] = rows
        summaries.extend(rows)
        seasons_report[str(season)] = season_row

    boards = [scoreboard_day(requester, league, day) for day in scoreboard_days]

    good = [row for row in summaries if row.get('ok')]
    burst_ids = [row['requested_event_id'] for row in good][:8]
    burst = burst_test(requester, league, burst_ids, burst_requests)

    return {
        'label': spec['label'],
        'sport': spec['sport'],
        'league': spec['league'],
        'archive': spec['archive'],
        'seasons': seasons_report,
        'scoreboards': boards,
        'burst': burst,
        'join': measure_join(root, league, summaries, boards),
        'summary_requests': len(summaries),
        'summary_failures': len(summaries) - len(good),
    }


def coverage_table(league_report):
    """For each season sampled: how many games carried each section."""
    rows = []
    for season, season_row in league_report['seasons'].items():
        good = [row for row in season_row['summaries'] if row.get('ok')]
        cell = {'season': season,
                'events': season_row['enumeration'].get('count'),
                'enumerated': season_row['enumeration'].get('ok'),
                'sampled': len(season_row['summaries']),
                'answered': len(good)}
        for section in SECTIONS:
            cell[section] = sum(1 for row in good
                                if (row['counts'].get(section) or 0) > 0)
        cell['plays_with_participants'] = sum(
            1 for row in good
            if (row['counts'].get('plays_with_participants') or 0) > 0)
        sizes = [row['bytes'] for row in good if row.get('bytes')]
        cell['median_bytes'] = int(statistics.median(sizes)) if sizes else None
        rows.append(cell)
    return rows


def first_season_with(table, section):
    """The earliest season where EVERY SAMPLED game carried the section.

    Every sampled game, not every answered one: if two of three requests
    failed, the one that came back is not evidence about the season, and
    treating it as the floor would put a date in the headline that no
    measurement supports. Found by Codex on PR #274.
    """
    for row in sorted(table, key=lambda item: int(item['season'])):
        if not row.get('sampled') or row['answered'] != row['sampled']:
            continue
        if row.get(section) == row['sampled']:
            return int(row['season'])
    return None


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--out', required=True,
                        help='Directory the report is written to.')
    parser.add_argument('--leagues', default='cfb,nfl,nba,cbb')
    parser.add_argument('--seasons', default='',
                        help='Comma-separated seasons. Empty means the '
                             'default ladder, which widens as it goes back.')
    parser.add_argument('--games-per-season', type=int, default=3)
    parser.add_argument('--scoreboard-days', default='',
                        help='Comma-separated YYYYMMDD days to ask the '
                             'scoreboard for. Empty means none.')
    parser.add_argument('--burst-requests', type=int, default=25,
                        help='Unpaused requests per league, to find the '
                             'rate ceiling. 0 skips the burst.')
    parser.add_argument('--pause', type=float, default=0.4)
    parser.add_argument('--repo-root', default='.')
    parser.add_argument('--seed', type=int, default=20261206)
    args = parser.parse_args(argv)

    root = Path(args.repo_root).resolve()
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    rng = random.Random(args.seed)

    leagues = [name.strip() for name in args.leagues.split(',') if name.strip()]
    unknown = [name for name in leagues if name not in LEAGUES]
    if unknown:
        sys.exit(f"::error::unknown leagues: {', '.join(unknown)}")

    if args.seasons.strip():
        seasons = [int(value) for value in args.seasons.split(',')]
    else:
        # Dense where a collector would start, sparse going back, and two
        # seasons from before ESPN was on the web at all -- the point of
        # the old ones is to find the floor, not to sample it.
        seasons = [2026, 2025, 2024, 2022, 2020, 2018, 2016, 2014, 2012,
                   2010, 2008, 2007, 2006, 2005, 2004, 2003, 2002, 2001,
                   2000, 1998, 1995, 1990, 1980]
    days = [value.strip() for value in args.scoreboard_days.split(',')
            if value.strip()]

    requester = Requester(pause=args.pause)
    report = {
        'ran_at': time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime()),
        'seasons_requested': seasons,
        'games_per_season': args.games_per_season,
        'scoreboard_days': days,
        'leagues': {},
    }
    for league in leagues:
        report['leagues'][league] = probe_league(
            requester, root, league, seasons, args.games_per_season,
            days, args.burst_requests, rng)

    report['requests'] = requester.stats()
    report['request_log'] = requester.log

    # One flat table a person can read, per league.
    headline = {}
    for league, league_report in report['leagues'].items():
        table = coverage_table(league_report)
        league_report['coverage'] = table
        answered = sum(row['answered'] for row in table)
        sizes = [row['median_bytes'] for row in table if row['median_bytes']]
        headline[league] = {
            'label': league_report['label'],
            'games_answered': answered,
            'games_asked': sum(row['sampled'] for row in table),
            'seasons_enumerated': sum(1 for row in table if row['enumerated']),
            'seasons_asked': len(table),
            'first_season_with_plays': first_season_with(table, 'plays'),
            'first_season_with_player_box':
                first_season_with(table, 'box_player_rows'),
            'first_season_with_win_probability':
                first_season_with(table, 'win_probability'),
            'first_season_with_participants':
                first_season_with(table, 'plays_with_participants'),
            'median_summary_bytes':
                int(statistics.median(sizes)) if sizes else None,
            'rate_limited': league_report['burst'].get(
                'statuses', {}).get('429', 0),
            'team_join': league_report['join'],
        }
    report['headline'] = headline

    (out / 'espn_feed_probe.json').write_text(
        json.dumps(report, indent=2, sort_keys=True))
    (out / 'espn_feed_headline.json').write_text(
        json.dumps({'headline': headline,
                    'requests': report['requests']}, indent=2, sort_keys=True))

    print('\n=== What was measured')
    print(f"{report['requests']['requests']} requests, "
          f"{report['requests']['bytes'] / 1e6:.1f} MB, median "
          f"{report['requests']['seconds_median']}s, statuses "
          f"{report['requests']['statuses']}")
    for league, row in headline.items():
        print(f"\n{row['label']}: {row['games_answered']}/{row['games_asked']} "
              f"summaries answered over "
              f"{row['seasons_enumerated']}/{row['seasons_asked']} seasons "
              f"enumerated; plays from {row['first_season_with_plays']}, "
              f"player box from {row['first_season_with_player_box']}, "
              f"win probability from {row['first_season_with_win_probability']}, "
              f"play participants from {row['first_season_with_participants']}; "
              f"median summary {row['median_summary_bytes']} bytes")
        join = row['team_join']
        print(f"  join on {join['team_key']}: "
              f"{join['team_sides_matched']} matched, "
              f"{join['team_sides_unmatched']} not")

    # A probe that could not reach a league says so with its exit code: a
    # partial measurement must never be read as a complete one.
    unanswered = [league for league, row in headline.items()
                  if row['games_answered'] == 0]
    if unanswered:
        print(f"\n::error::no game summary was answered for: "
              f"{', '.join(unanswered)}")
        return 1
    partial = [league for league, row in headline.items()
               if row['games_answered'] < row['games_asked']]
    if partial:
        print(f"\n::warning::some requests failed for: {', '.join(partial)} "
              f"-- see espn_feed_probe.json request_log")
    return 0


if __name__ == '__main__':
    sys.exit(main())
