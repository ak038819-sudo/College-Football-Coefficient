"""Career honours: what a man won, resolved to a person of this archive.

WHERE THIS COMES FROM, AND WHAT IT IS NOT. The archive's own feed publishes
fourteen datasets and not one of them is awards; every honour here comes from
HoopsHype's public `nba-player-data` repository, which is a different source
with a different editor. That is why every row stored carries `resolved_by`
and why nothing is summed with anything the feed measured: this layer says
"he was named Most Valuable Player in 2025", which is a citation, not a
measurement of ours.

THE SEASON CONVENTION WAS CHECKED, NOT ASSUMED. A source that called 2024-25
"2024" would put every badge one year out and still look entirely plausible,
so it was read against known winners before any of this was written: YEAR
2025 is Shai Gilgeous-Alexander as Most Valuable Player, 2024 is Nikola
Jokic, 2023 is Joel Embiid, and NBA Champion 2025 is Oklahoma City. The
source therefore names a season for the year it ENDS, which is this
archive's own convention — see `identity.season_label`.

NOT EVERY YEAR IS A SEASON. A Hall of Fame row's year is the year of
induction and an anniversary team's is the year the team was picked, so
`CALENDAR_AWARDS` lists them and a page prints "1997" for those and
"1996-97" for the rest. Carmelo Anthony's Hall of Fame row says 2025, and
rendering that as "2024-25" would be wrong about the one fact the badge
exists to state.

HOW A NAME BECOMES A PERSON, measured on 2026-12-02 against the 2,642
players this archive carries: 5,839 of the 10,660 rows resolve to one of
830 people, 4,820 belong to somebody this archive has never carried (a
player who retired before 2002, a coach, an Olympian) and exactly ONE is
ambiguous. The four rules, in order:

1. The whole name, suffix and all. `Gary Payton II` is NOT `Gary Payton`,
   which is the trap in folding suffixes away: the two are father and son
   and the father has the awards. 5,747 rows.
2. The name with the suffix folded away, where the first rule found nobody
   at all -- one provider's `Jr.` is another's nothing. 85 rows.
3. A birth year the source itself puts in brackets -- it writes
   `Chris Smith (1970)` precisely because there is more than one -- matched
   against the person's own date of birth. 5 rows. Applied only when it
   leaves somebody: a person of ours with no date of birth recorded must not
   be ruled out by a field we do not have.
4. The season, where a name is still held by more than one man: the award's
   year has to fall inside the span the archive has him playing. 2 rows.

Anything left is QUARANTINED in `person_award_unresolved` with the reason,
never guessed into the table. The one ambiguous row is a 1990 World Cup
medal, which no page would have drawn anyway.
"""

import argparse
import json
import sys
import time
import unicodedata
from collections import Counter, defaultdict
from datetime import datetime, timezone
from re import compile as regex, sub
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from . import source
from .store import connect, record_snapshot

AWARDS_URL = ('https://raw.githubusercontent.com/jsierrahoopshype/'
              'nba-player-data/main/awards.json')

# The four columns the file has carried since it was first read. A renamed
# column must stop the run: a parser that shrugged and read nothing would
# publish an archive whose badges had all quietly disappeared, which looks
# exactly like a league where nobody won anything.
COLUMNS = ('PLAYER / COACH', 'AWARD', 'YEAR', 'TEAM')

# 1947 is the first season the file carries (the Basketball Association of
# America's first) and nothing may claim a year outside what a basketball
# season could be.
FIRST_YEAR = 1947
LAST_YEAR = 2200

# Years that are NOT seasons. A Hall of Fame row is dated by its induction
# and an anniversary team by the year it was named, so neither may be drawn
# as "1996-97"; an Olympic or World Cup medal is dated by the tournament,
# which is a single summer.
CALENDAR_AWARDS = frozenset({
    'Hall of Fame',
    'NBA Top-50',
    'NBA Top-75',
    'HoopsHype Top-78',
    'Lifetime Achievement Award',
    'Olympic Gold', 'Olympic Silver', 'Olympic Bronze', 'Olympic MVP',
    'FIBA Olympics All-Star Five',
    'World Cup Gold', 'World Cup Silver', 'World Cup Bronze',
    'World Cup MVP',
})

# `Chris Smith (1970)`: the source's own way of telling two men of one name
# apart, and the only birth date it gives.
BIRTH_YEAR_IN_NAME = regex(r'\((\d{4})\)\s*$')
SUFFIXES = regex(r'\b(jr|sr|ii|iii|iv|v)\b')

ATTEMPTS = 5
BACKOFF_SECONDS = 2.0
TIMEOUT_SECONDS = 120
RETRYABLE_STATUS = frozenset({408, 425, 429, 500, 502, 503, 504})
# The file is 1.1 MB. An order of magnitude of headroom still refuses a
# redirect to something that is not this list.
MAX_BYTES = 32 * 1024 * 1024

PERSON_SQL = """
    SELECT person_key, full_name, date_of_birth, first_season, last_season
      FROM person
"""


class AwardsError(RuntimeError):
    """The honours could not be fetched, or are not what was expected."""


def fetch(url=AWARDS_URL, *, opener=None, sleep=None, attempts=ATTEMPTS):
    """The awards file as bytes. Retries 5xx and timeouts, never a 404.

    The status check is INSIDE the retried call so that a 503 backs off
    while a 404 fails at once, and the sleep function is resolved here
    rather than as a def-time default, because a default argument binds at
    def time and silently defeats any test that patches it. Both are rules
    this repository learned by having them wrong -- see `source.fetch_asset`.
    """
    open_url = opener if opener is not None else urlopen
    wait = sleep if sleep is not None else time.sleep
    last = None
    for attempt in range(1, attempts + 1):
        try:
            request = Request(url, headers={'User-Agent': source.USER_AGENT})
            with open_url(request, timeout=TIMEOUT_SECONDS) as response:
                status = getattr(response, 'status', 200) or 200
                if status >= 400:
                    raise HTTPError(url, status, 'error', {}, None)
                body = response.read(MAX_BYTES + 1)
            if len(body) > MAX_BYTES:
                raise AwardsError(f'{url} is larger than expected; refusing '
                                  'rather than loading it')
            if not body:
                raise AwardsError(f'{url} came back empty')
            return body
        except HTTPError as error:
            last = error
            if error.code not in RETRYABLE_STATUS:
                raise AwardsError(
                    f'{url} failed with HTTP {error.code}') from error
        except (URLError, TimeoutError, OSError) as error:
            last = error
        if attempt < attempts:
            wait(BACKOFF_SECONDS * (2 ** (attempt - 1)))
    raise AwardsError(f'{url} failed after {attempts} attempts: '
                      f'{type(last).__name__}')


def parse(body):
    """The file as `[{'name', 'award', 'year', 'team'}]`, or a refusal.

    An unreadable row is refused rather than skipped. A loader that skipped
    them would turn a renamed column into an archive where nobody has ever
    won anything, and nothing downstream could tell that from the truth.
    """
    try:
        rows = json.loads(body)
    except (ValueError, TypeError) as error:
        raise AwardsError('The awards file is not JSON') from error
    if not isinstance(rows, list) or not rows:
        raise AwardsError('The awards file is not a non-empty list')
    missing = [name for name in COLUMNS
               if not isinstance(rows[0], dict) or name not in rows[0]]
    if missing:
        raise AwardsError(
            'The awards file no longer carries ' + ', '.join(repr(one)
                                                             for one in missing)
            + '. It now carries '
            + ', '.join(repr(one) for one in sorted(rows[0]))
            + ' -- the parser must be rewritten against those rather than '
              'reading nothing.')
    parsed = []
    for index, row in enumerate(rows):
        name = str(row.get(COLUMNS[0]) or '').strip()
        award = str(row.get(COLUMNS[1]) or '').strip()
        year = str(row.get(COLUMNS[2]) or '').strip()
        if not name or not award:
            raise AwardsError(f'Row {index} names no player or no award: '
                              f'{row!r}')
        if not year.isdigit() or not FIRST_YEAR <= int(year) <= LAST_YEAR:
            raise AwardsError(f'Row {index} has year {year!r}, which is not '
                              f'a year between {FIRST_YEAR} and {LAST_YEAR}')
        parsed.append(dict(name=name, award=award, year=int(year),
                           team=str(row.get(COLUMNS[3]) or '').strip() or None))
    return parsed


def _fold(name):
    folded = unicodedata.normalize('NFKD', str(name))
    return folded.encode('ascii', 'ignore').decode('ascii').lower()


def strict_name(name):
    """A name folded to letters, KEEPING any suffix: `garypaytonii`."""
    return sub(r'[^a-z]', '', _fold(name))


def loose_name(name):
    """The same name with a generational suffix folded away: `garypayton`.

    Used only as a fallback, because folding the suffix away makes a father
    and his son one person and the father is the one with the awards.
    """
    return sub(r'[^a-z]', '', SUFFIXES.sub('', _fold(name)))


def split_birth_year(name):
    """`('Chris Smith', '1970')`, or the name and None."""
    found = BIRTH_YEAR_IN_NAME.search(name)
    if not found:
        return name, None
    return BIRTH_YEAR_IN_NAME.sub('', name).strip(), found.group(1)


def people_index(connection):
    """`(strict, loose)`, each a normalised name to a list of person rows."""
    strict, loose = defaultdict(list), defaultdict(list)
    for row in connection.execute(PERSON_SQL):
        person = dict(person_key=row['person_key'],
                      full_name=row['full_name'],
                      birth_year=(str(row['date_of_birth'])[:4]
                                  if row['date_of_birth'] else None),
                      first_season=row['first_season'],
                      last_season=row['last_season'])
        strict[strict_name(row['full_name'])].append(person)
        loose[loose_name(row['full_name'])].append(person)
    return strict, loose


def resolve_one(row, strict, loose):
    """`(person, how)` for one award row, or `(None, reason)`.

    The four rules of the module docstring, in that order.
    """
    name, born = split_birth_year(row['name'])
    candidates = strict.get(strict_name(name))
    how = 'name'
    if not candidates:
        candidates = loose.get(loose_name(name))
        how = 'name without suffix'
    if not candidates:
        return None, 'no archive player of that name'
    if born:
        narrowed = [one for one in candidates if one['birth_year'] == born]
        # Only when it leaves somebody. A person of ours with no date of
        # birth recorded must not be ruled out by a field we do not have.
        if narrowed:
            candidates, how = narrowed, how + ' and birth year'
    if len(candidates) == 1:
        return candidates[0], how
    played = [one for one in candidates
              if one['first_season'] and one['last_season']
              and one['first_season'] <= row['year'] <= one['last_season']]
    if len(played) == 1:
        return played[0], 'name and season'
    return None, 'ambiguous name'


def resolve(rows, strict, loose):
    """`(stored, unresolved)`.

    `stored` rows carry an `occurrence`, which counts a repeat: a man can be
    Player of the Week twice in one season, the file says so twice, and a key
    of person, award and season alone would silently keep one of them.
    """
    stored, unresolved = [], []
    seen = Counter()
    for row in rows:
        person, how = resolve_one(row, strict, loose)
        if person is None:
            unresolved.append(dict(name=row['name'], award=row['award'],
                                   year=row['year'], reason=how))
            continue
        key = (person['person_key'], row['award'], row['year'])
        seen[key] += 1
        stored.append(dict(person_key=person['person_key'],
                           award=row['award'], season=row['year'],
                           occurrence=seen[key], team_name=row['team'],
                           resolved_by=how))
    return stored, unresolved


def replace_all(connection, stored, unresolved, *, snapshot_id=None):
    """Both tables rewritten from scratch. Safe to run twice by design.

    The source is one file read whole on every run, so there is no partial
    state to preserve: a row that has gone from the file has gone from the
    archive, and leaving it behind would publish a badge the source has
    withdrawn.
    """
    connection.execute('DELETE FROM person_award')
    connection.execute('DELETE FROM person_award_unresolved')
    connection.executemany(
        'INSERT INTO person_award (person_key, award, season, occurrence,'
        ' team_name, resolved_by, snapshot_id)'
        ' VALUES (:person_key, :award, :season, :occurrence, :team_name,'
        '         :resolved_by, :snapshot_id)',
        [dict(row, snapshot_id=snapshot_id) for row in stored])
    connection.executemany(
        'INSERT OR IGNORE INTO person_award_unresolved'
        ' (label, award, season, reason, snapshot_id)'
        ' VALUES (:name, :award, :year, :reason, :snapshot_id)',
        [dict(row, snapshot_id=snapshot_id) for row in unresolved])
    connection.commit()
    return dict(stored=len(stored), quarantined=len(unresolved))


def coverage(connection):
    """What the layer carries, for the export's own summary line."""
    row = connection.execute(
        'SELECT (SELECT COUNT(*) FROM person_award) AS awards,'
        '       (SELECT COUNT(DISTINCT person_key) FROM person_award)'
        '           AS people,'
        '       (SELECT COUNT(DISTINCT award) FROM person_award) AS kinds,'
        '       (SELECT COUNT(*) FROM person_award_unresolved)'
        '           AS quarantined').fetchone()
    return dict(row) if row else {}


def ingest(connection, *, url=AWARDS_URL, opener=None, sleep=None):
    """Fetch, resolve and store. Returns what it did, for the summary."""
    stamp = datetime.now(timezone.utc).isoformat(timespec='seconds')
    rows = parse(fetch(url, opener=opener, sleep=sleep))
    strict, loose = people_index(connection)
    stored, unresolved = resolve(rows, strict, loose)
    snapshot_id = record_snapshot(connection, 'awards', stamp,
                                  source=url,
                                  source_revision=source.source_revision(),
                                  rows_seen=len(rows), notes=url)
    written = replace_all(connection, stored, unresolved,
                          snapshot_id=snapshot_id)
    return dict(seen=len(rows),
                people=len({one['person_key'] for one in stored}),
                kinds=len({one['award'] for one in stored}),
                reasons=Counter(one['reason'] for one in unresolved),
                **written)


def summarise(report):
    lines = ['%d rows read, %d resolved to %d people across %d kinds of '
             'honour, %d quarantined'
             % (report['seen'], report['stored'], report['people'],
                report['kinds'], report['quarantined'])]
    for reason, count in sorted(report['reasons'].items()):
        lines.append('    %6d  %s' % (count, reason))
    return '\n'.join(lines)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--db', default=None)
    parser.add_argument('--url', default=AWARDS_URL)
    args = parser.parse_args(argv)
    connection = connect(args.db)
    try:
        if connection.execute(
                'SELECT 1 FROM person LIMIT 1').fetchone() is None:
            print('This database carries no people, so there is nobody to '
                  'resolve an honour to. Run src/nba/people.py first.')
            return 1
        report = ingest(connection, url=args.url)
    finally:
        connection.close()
    print(summarise(report))
    return 0


if __name__ == '__main__':
    sys.exit(main())
