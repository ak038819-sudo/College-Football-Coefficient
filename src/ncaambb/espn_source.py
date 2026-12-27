"""ESPN's own play-by-play for men's college basketball, fetched and reduced.

WHY THIS EXISTS. The basketball archive has games, box scores and rosters and
NOT ONE PLAY. There is no play table in `schema.sql`, so nothing on a
possession, a shot or who took it. ESPN publishes all of it on a public
endpoint, and (measured 2026-12-06, `docs/espn-feed-probe.md`) a basketball
play there carries BOTH the athlete who made it and the coordinate it was
taken from, back to 2006 -- which is the one thing no feed this project pays
for has ever given it.

THE JOIN IS FREE AND EXACT. CBBD sends `sourceId` on every game, and that
value IS ESPN's event id: game 209753 is event 401817527, and all 6,072 games
of the season in progress carry one. So a play reaches our own game by an id
the provider itself published, never by a name or a date.

WHAT IS KEPT, AND WHAT IS DROPPED. The raw summary is tens to hundreds of
kilobytes a game and is never stored: it is reduced in memory and discarded.
What survives is one positional row a play -- sequence, period, the clock in
seconds remaining, the team, the athletes named, the kind of play, whether it
scored and for how much, the score after it, and the shot coordinate. ESPN's
prose description is NOT kept: it is their editorial copy, it is the bulkiest
field by far, and nothing we would compute reads it.

AND ONLY THE PLAYS A MEASURE READS, which is Austin's call of 2026-12-07. The
whole archive does not fit: 415 MB for the thirteen seasons we hold and about
703 MB to reach 2006, against roughly 539 MB of headroom under the Pages
ceiling. So a play is stored when it SCORED or was a SHOT -- see `KEEP_RULE`
below for what that costs and what it does not.

THE CONTRACT FAILS LOUDLY. These endpoints are undocumented and unversioned,
so a reduction that quietly tolerates a missing field writes a column of
nulls and calls it data. Every play must carry the fields in `REQUIRED`, and a
game whose plays do not is reported as a fault rather than stored short.
Fields we have never seen before are reported too -- that is how the next
change to the feed announces itself.
"""

from __future__ import annotations

import json
import time
import urllib.error
import urllib.parse
import urllib.request

SUMMARY = ('https://site.api.espn.com/apis/site/v2/sports/basketball/'
           'mens-college-basketball/summary')
USER_AGENT = ('elocast-cbb-plays/1 '
              '(+https://github.com/ak038819-sudo/'
              'College-Football-Coefficient)')
HEADERS = {'User-Agent': USER_AGENT, 'Accept': 'application/json'}
ATTEMPTS = 4
BACKOFF_SECONDS = 2.0
TIMEOUT_SECONDS = 45
RETRYABLE_STATUS = frozenset({408, 425, 429, 500, 502, 503, 504})
# A summary measured 96 KB to 440 KB across 2002-2026. Two orders of
# magnitude of headroom still refuses a redirect to something that is not one.
MAX_BYTES = 32 * 1024 * 1024

# Every play must have these. `clock` and `period` place it in the game,
# `type` says what it was, and `sequenceNumber` orders it -- without any one
# of them the row cannot be used for anything we would build.
REQUIRED = ('id', 'period', 'clock', 'type', 'sequenceNumber')
# Everything the feed was measured to send on a play. A key outside this set
# is how a change in the feed tells us it happened.
KNOWN_PLAY_KEYS = frozenset({
    'id', 'sequenceNumber', 'type', 'text', 'shortDescription', 'awayScore',
    'homeScore', 'period', 'clock', 'scoringPlay', 'scoreValue', 'team',
    'participants', 'wallclock', 'shootingPlay', 'coordinate',
    'pointsAttempted', 'mediaId',
})


class EspnError(RuntimeError):
    """A request to ESPN failed. Never carries a response body."""


class NoPlaysPublished(RuntimeError):
    """ESPN calls the game final and publishes no play-by-play for it.

    SEPARATE FROM A FAULT, because it is not one. Measured over the whole
    2025-26 season (run 48335525693): 25 of 6,300 finished games, 0.4%. No
    retry and no fix gets those plays, so treating each one as a failure
    makes every season collection red and teaches a reader to ignore red.
    It is a GAP IN THE FEED: counted, named, and reported as such, and only
    a share of them above `espn_plays.TOLERATED_GAP_SHARE` fails a run.
    """


class PlayShapeError(RuntimeError):
    """A game's plays did not match the contract this module reduces.

    Separate from a transport failure, because the two need opposite
    handling: a 503 is retried and a changed payload must stop the run and
    be looked at by a person.
    """


def get_summary(event_id, *, opener=None, sleeper=None, attempts=ATTEMPTS):
    """One game's summary. Retries 429 and 5xx; fails at once on 404.

    `opener` and `sleeper` are resolved HERE, not as def-time defaults: a
    default argument binds when the function is defined, which silently
    defeats a test that patches the module attribute. This project has been
    caught by that twice.
    """
    open_url = opener if opener is not None else urllib.request.urlopen
    sleep = sleeper if sleeper is not None else time.sleep
    url = f'{SUMMARY}?{urllib.parse.urlencode({"event": event_id})}'
    for attempt in range(1, attempts + 1):
        request = urllib.request.Request(url, headers=HEADERS)
        try:
            with open_url(request, timeout=TIMEOUT_SECONDS) as response:
                raw = response.read(MAX_BYTES + 1)
                if len(raw) > MAX_BYTES:
                    raise EspnError(f'Event {event_id} answered over '
                                    f'{MAX_BYTES} bytes')
                try:
                    return json.loads(raw), len(raw)
                except ValueError as exc:
                    raise EspnError(f'Event {event_id} did not answer JSON: '
                                    f'{exc}') from None
        except urllib.error.HTTPError as exc:
            if exc.code not in RETRYABLE_STATUS or attempt == attempts:
                raise EspnError(f'Event {event_id} refused with HTTP '
                                f'{exc.code}') from None
        except urllib.error.URLError as exc:
            if attempt == attempts:
                raise EspnError(f'Event {event_id} could not be reached: '
                                f'{exc.reason}') from None
        sleep(BACKOFF_SECONDS * attempt)
    raise EspnError(f'Event {event_id} was never answered')


def _rows(value):
    return value if isinstance(value, list) else []


def clock_seconds(play):
    """Seconds left in the period, from ESPN's `clock`.

    Returns None when the feed sends no usable clock. It is NOT coerced to
    zero: `Number.isFinite(Number(null))` being true for null is a trap this
    project has hit three times, and a missing clock read as 0:00 puts a play
    at the end of a period it happened in the middle of.
    """
    clock = play.get('clock')
    if not isinstance(clock, dict):
        return None
    value = clock.get('displayValue')
    if not isinstance(value, str) or ':' not in value:
        return None
    minutes, _, seconds = value.partition(':')
    try:
        return int(minutes) * 60 + int(float(seconds))
    except ValueError:
        return None


# A COORDINATE IS NOT ALWAYS A LOCATION. The first real collection (run
# 47665168271, 60 games) reported that 100% of plays carried a shot
# coordinate -- including free throws, substitutions and the end of a period,
# which have no location at all. ESPN sends a SENTINEL on a play that has
# none, far outside any court, so a coordinate is kept only when it is
# plausible and the sentinels are counted separately rather than stored as
# shot locations. The bound is deliberately generous: ESPN's court grid runs
# to a few tens in each axis, so a hundred admits every real location and
# admits no sentinel.
COORDINATE_BOUND = 100


def plausible_coordinate(x, y):
    """The pair, or (None, None) when the feed sent a placeholder."""
    if x is None or y is None:
        return None, None
    if abs(x) > COORDINATE_BOUND or abs(y) > COORDINATE_BOUND:
        return None, None
    return x, y


def _int(value):
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return int(value)
    if isinstance(value, str) and value.strip().lstrip('-').isdigit():
        return int(value)
    return None


def athlete_ids(play):
    """The ESPN athlete ids a play names, in the order the feed lists them."""
    ids = []
    for participant in _rows(play.get('participants')):
        if not isinstance(participant, dict):
            continue
        athlete = participant.get('athlete')
        value = _int(athlete.get('id')) if isinstance(athlete, dict) else None
        if value is not None:
            ids.append(value)
    return ids


# The positional row written per play. Named here once, because a reader of
# the stored file has nothing else to go by and a silent reordering would
# reinterpret every number in the archive.
PLAY_FIELDS = ('sequence', 'period', 'clock_seconds', 'team_id', 'athlete_ids',
               'type_id', 'scoring', 'shooting', 'score_value',
               'points_attempted', 'home_score', 'away_score', 'x', 'y')


# WHAT A MEASURE READS. Austin chose this on 2026-12-07, over keeping fewer
# seasons and over an archive outside the published repository: store shots,
# scores and the players involved, and drop the rest.
#
# THE RULE: a play is kept when it SCORED or was a SHOT. That keeps every
# field-goal attempt and every free throw, with the shooter and the location
# it was taken from, and every change to the score with the clock it happened
# on -- which is what a rating, a shot chart and a win-probability curve
# read. It drops rebounds, turnovers, fouls, steals as their own rows,
# substitutions, timeouts, jump balls and period boundaries.
#
# WHAT THE DROP DOES NOT COST: the possession estimate. It is built from
# field-goal attempts, free-throw attempts, turnovers and offensive rebounds,
# and this archive ALREADY holds team and player box scores for every one of
# these games -- so the two inputs this rule drops are still counted there.
# What is lost is WHEN in the game a rebound or a turnover happened, not that
# it happened. Anything that needs that has to refetch, which is the cost
# Austin accepted.
KEEP_RULE = 'measured'
KEEP_EVERYTHING = 'everything'
KEEP_CHOICES = (KEEP_RULE, KEEP_EVERYTHING)


def is_measured(row):
    """Whether a reduced row is one a measure reads: it scored, or it shot."""
    return bool(row[PLAY_FIELDS.index('scoring')]
                or row[PLAY_FIELDS.index('shooting')])


def reduce_play(play):
    """One play as a positional row. Raises PlayShapeError on a missing field."""
    missing = [name for name in REQUIRED if play.get(name) in (None, '')]
    if missing:
        raise PlayShapeError(
            f'A play is missing {", ".join(missing)}; the feed has changed '
            'shape and nothing is stored for this game')
    kind = play.get('type')
    coordinate = play.get('coordinate')
    coordinate = coordinate if isinstance(coordinate, dict) else {}
    team = play.get('team')
    return [
        _int(play.get('sequenceNumber')),
        _int(play.get('period', {}).get('number')
             if isinstance(play.get('period'), dict) else play.get('period')),
        clock_seconds(play),
        _int(team.get('id')) if isinstance(team, dict) else None,
        athlete_ids(play),
        _int(kind.get('id')) if isinstance(kind, dict) else None,
        1 if play.get('scoringPlay') is True else 0,
        1 if play.get('shootingPlay') is True else 0,
        _int(play.get('scoreValue')),
        _int(play.get('pointsAttempted')),
        _int(play.get('homeScore')),
        _int(play.get('awayScore')),
        *plausible_coordinate(_int(coordinate.get('x')),
                              _int(coordinate.get('y'))),
    ]


def play_type_names(plays):
    """The id-to-name map for the play kinds seen, so a row stays readable."""
    names = {}
    for play in plays:
        kind = play.get('type')
        if isinstance(kind, dict):
            identifier, text = _int(kind.get('id')), kind.get('text')
            if identifier is not None and isinstance(text, str) and text:
                names[identifier] = text
    return names


def reduce_summary(payload, *, event_id=None, expect_complete=False,
                   keep=KEEP_RULE):
    """A game summary reduced to what we would compute from.

    Returns a dict with the rows, the play-kind names, the unknown keys the
    feed carried, and what the summary said about the game itself. Raises
    PlayShapeError when a play does not match the contract, and when a
    FINISHED game carries no plays at all -- a final with an empty
    play-by-play is a feed problem, not a game nobody played.

    `keep` is `KEEP_RULE` ('measured', the default: shots and scores only) or
    `KEEP_EVERYTHING`. EVERY play is reduced either way, so a change in the
    feed's shape still stops the run even where the changed play would not
    have been stored -- the filter is applied after the contract, never
    instead of it.
    """
    if keep not in KEEP_CHOICES:
        raise ValueError(f'keep must be one of {KEEP_CHOICES}, not {keep!r}')
    if not isinstance(payload, dict):
        raise PlayShapeError('A summary must be an object')
    plays = [play for play in _rows(payload.get('plays'))
             if isinstance(play, dict)]
    header = payload.get('header') if isinstance(payload.get('header'),
                                                 dict) else {}
    competition = (_rows(header.get('competitions')) or [{}])[0]
    competition = competition if isinstance(competition, dict) else {}
    status = competition.get('status') if isinstance(
        competition.get('status'), dict) else {}
    kind = status.get('type') if isinstance(status.get('type'), dict) else {}
    state = kind.get('state')
    completed = kind.get('completed') is True

    # `expect_complete` is what the ARCHIVE says, and it outranks the feed's
    # own flag. A summary that carries no completion metadata at all -- an
    # empty object, or a response that lost its header -- would otherwise
    # pass the check below as "a game that has not finished", be stored with
    # no plays, and then be skipped by every later run. Found by Codex on
    # PR #275.
    if (completed or expect_complete) and not plays:
        raise NoPlaysPublished(
            f'Event {event_id} is finished and ESPN publishes no plays for '
            'it; no retry recovers them, so this is a gap in the feed '
            'rather than a game without possessions')
    if expect_complete and not completed:
        raise PlayShapeError(
            f'Event {event_id} is final in our archive but ESPN does not '
            f'call it completed (state {state!r}); a partial play-by-play '
            'stored now would never be collected again')

    unknown = sorted({key for play in plays for key in play}
                     - KNOWN_PLAY_KEYS)
    # Each reduced row stays paired with the play it came from, so a count
    # about the feed and a count about the archive are never mixed up once
    # the filter has removed rows.
    pairs = [(reduce_play(play), play) for play in plays]
    # Out of order is not a fault -- the feed is ordered already -- but it is
    # worth storing sorted, so a reader never has to trust that.
    pairs.sort(key=lambda pair: (pair[0][0] if pair[0][0] is not None else 0))
    every = [row for row, _ in pairs]
    names = play_type_names(plays)
    if keep == KEEP_EVERYTHING:
        held, dropped = pairs, []
    else:
        held = [pair for pair in pairs if is_measured(pair[0])]
        dropped = [row for row, _ in pairs if not is_measured(row)]
    rows = [row for row, _ in held]
    # WHAT WENT, BY NAME. A size saving reported as a percentage says nothing
    # about what the archive can no longer answer; a tally by play kind says
    # exactly what was given up, so the next idea can be checked against it
    # before anyone refetches a season.
    dropped_by_type = {}
    kind_of = PLAY_FIELDS.index('type_id')
    for row in dropped:
        label = names.get(row[kind_of]) or f'type {row[kind_of]}'
        dropped_by_type[label] = dropped_by_type.get(label, 0) + 1
    with_athlete = sum(1 for row in rows if row[4])
    located = [row for row in rows
               if row[12] is not None and row[13] is not None]
    shots = [row for row in rows if row[7]]
    # A coordinate is only interesting where the play could have one, so the
    # share is reported against the SHOTS, not against every play.
    shots_located = sum(1 for row in shots
                        if row[12] is not None and row[13] is not None)
    # Counted over the plays that are STORED, so it sits beside
    # `with_coordinate` and not beside a number about the whole feed.
    placeholder = sum(
        1 for _, play in held
        if isinstance(play.get('coordinate'), dict)
        and plausible_coordinate(_int(play['coordinate'].get('x')),
                                 _int(play['coordinate'].get('y')))
        == (None, None))
    return {
        'event_id': str(header.get('id') or event_id or ''),
        'state': state,
        'completed': completed,
        'fields': list(PLAY_FIELDS),
        'keep': keep,
        'plays': rows,
        # Only the kinds actually stored, so a reader of the file is never
        # given a legend for rows that are not in it.
        'type_names': {identifier: text for identifier, text in names.items()
                       if identifier in {row[kind_of] for row in rows}},
        'unknown_play_keys': unknown,
        'counts': {
            'plays': len(rows),
            'plays_in_feed': len(every),
            'plays_dropped': len(dropped),
            'dropped_by_type': dropped_by_type,
            'with_athlete': with_athlete,
            'with_coordinate': len(located),
            'placeholder_coordinate': placeholder,
            'shooting': len(shots),
            'shots_with_coordinate': shots_located,
            'scoring': sum(row[6] for row in rows),
        },
    }
