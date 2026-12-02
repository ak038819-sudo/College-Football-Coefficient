#!/usr/bin/env python3
"""What the Kaggle awards dataset actually holds, printed and not stored.

WHY THIS EXISTS. The development container cannot reach Kaggle's download
endpoint without a key, and a key must never live here, so the shapes of
these files cannot be read where the parser is written. Writing a parser
against a guessed column name is how a layer reaches main looking correct
and carrying nothing; this prints the real columns, the real season range
and the real award names first, so the parser is written against measured
shapes.

It downloads, reads and prints. It writes no database, commits nothing, and
touches no published file, so it cannot roll anything back.

The dataset is `sumitrodatta/nba-aba-baa-stats`, CC0, read on 2026-12-01:
its data card lists all-star selections, end of season teams and awards
voting results, and says each player's id is their Basketball-Reference
page slug.
"""

import argparse
import csv
import io
import os
import sys
import zipfile
from collections import Counter
from urllib.error import HTTPError
from urllib.request import Request, urlopen

DATASET = 'sumitrodatta/nba-aba-baa-stats'
DOWNLOAD = f'https://www.kaggle.com/api/v1/datasets/download/{DATASET}'
TIMEOUT_SECONDS = 180
# The dataset is a few tens of megabytes. An order of magnitude of headroom
# still refuses a redirect to something that is not this archive.
MAX_BYTES = 512 * 1024 * 1024
# The files this layer would read. Everything else in the zip is statistics
# the archive already has from its own feed.
WANTED = (
    'Player Award Shares.csv',
    'End of Season Teams.csv',
    'All-Star Selections.csv',
    'Player Career Info.csv',
)
USER_AGENT = ('elocast-nba/1 '
              '(+https://github.com/ak038819-sudo/College-Football-Coefficient)')


class ProbeError(RuntimeError):
    """The dataset could not be fetched or is not what was expected."""


def credentials(env=None):
    """The Kaggle username and key, or a refusal naming what is missing.

    Read from the environment and never from a file in the repository: the
    key lives as a repository secret, the way CFBD_API_KEY does, and a run
    without it must say so rather than fetching nothing and reporting zero
    rows, which reads exactly like a dataset that has emptied.
    """
    source = os.environ if env is None else env
    user = (source.get('KAGGLE_USERNAME') or '').strip()
    key = (source.get('KAGGLE_KEY') or '').strip()
    missing = [name for name, value
               in (('KAGGLE_USERNAME', user), ('KAGGLE_KEY', key))
               if not value]
    if missing:
        raise ProbeError(
            'Not set: ' + ', '.join(missing) + '. Add them as repository '
            'secrets; Kaggle will not serve a download without them.')
    return user, key


def fetch(url=DOWNLOAD, *, env=None, opener=None):
    """The dataset zip as bytes, or a refusal that says which failure it was.

    A 401 and a 403 mean different things to whoever reads the log — the
    first is a key the account does not recognise, the second a key that is
    recognised and not entitled — so they are named rather than folded into
    one "fetch failed".
    """
    user, key = credentials(env)
    open_url = opener if opener is not None else urlopen
    request = Request(url, headers={'User-Agent': USER_AGENT})
    # Kaggle's own documented scheme for its API: the token as HTTP basic
    # auth, username and key.
    import base64
    token = base64.b64encode(f'{user}:{key}'.encode()).decode()
    request.add_header('Authorization', f'Basic {token}')
    try:
        with open_url(request, timeout=TIMEOUT_SECONDS) as response:
            body = response.read(MAX_BYTES + 1)
    except HTTPError as error:
        if error.code == 401:
            raise ProbeError(
                'Kaggle answered 401: the username and key are not a pair '
                'it recognises. Create a fresh token and replace both '
                'secrets.') from error
        if error.code == 403:
            raise ProbeError(
                'Kaggle answered 403: the key is recognised but not allowed '
                'this dataset. Open the dataset once while signed in and '
                'accept its terms, then run this again.') from error
        raise ProbeError(f'Kaggle answered HTTP {error.code}') from error
    if len(body) > MAX_BYTES:
        raise ProbeError('The download is larger than expected; refusing '
                         'rather than reading it.')
    if not body:
        raise ProbeError('Kaggle answered with an empty body.')
    # A redirect to an HTML error page is a 200 with a body. Without this
    # check it would be unzipped later and fail as a corrupt archive, which
    # hides what actually went wrong.
    if body[:2] != b'PK':
        raise ProbeError('That is not a zip file. The first bytes are '
                         f'{body[:16]!r}, which is usually an error page.')
    return body


def describe(name, raw, rows_shown=3):
    """One file's columns, size, season range and award names, as text."""
    text = raw.decode('utf-8-sig', errors='replace')
    reader = csv.DictReader(io.StringIO(text))
    columns = reader.fieldnames or []
    rows = list(reader)
    lines = [f'--- {name}',
             f'    rows: {len(rows)}',
             f'    columns: {", ".join(columns)}']
    seasons = [int(row['season']) for row in rows
               if str(row.get('season', '')).strip().lstrip('-').isdigit()]
    if seasons:
        lines.append(f'    season: {min(seasons)} to {max(seasons)}')
    # WHICH YEAR A SEASON IS. The archive calls 2026-27 "2027"; if this
    # source calls it 2026 every badge would land a year out, so the newest
    # season is printed for a person to read against the calendar.
    for column in ('award', 'type', 'lg', 'number_tm'):
        if column in columns:
            counts = Counter(row.get(column) for row in rows)
            lines.append(f'    {column}: {len(counts)} distinct')
            for value, count in counts.most_common(25):
                lines.append(f'        {count:>6}  {value}')
    for row in rows[:rows_shown]:
        lines.append(f'    sample: {row}')
    return '\n'.join(lines)


def report(body, wanted=WANTED):
    """The probe's whole output for a downloaded zip."""
    archive = zipfile.ZipFile(io.BytesIO(body))
    present = archive.namelist()
    lines = [f'The archive holds {len(present)} files.', '']
    for name in sorted(present):
        lines.append(f'  {name}')
    lines.append('')
    for name in wanted:
        if name not in present:
            lines.append(f'--- {name}\n    NOT IN THE ARCHIVE under that '
                         'name. The parser must be written against whichever '
                         'of the names above carries it.')
            continue
        lines.append(describe(name, archive.read(name)))
        lines.append('')
    return '\n'.join(lines)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--url', default=DOWNLOAD,
                        help='Override the download URL (for a dry run).')
    args = parser.parse_args(argv)
    try:
        body = fetch(args.url)
    except ProbeError as error:
        print(f'Refused: {error}', file=sys.stderr)
        return 1
    print(f'Downloaded {len(body)} bytes from Kaggle.\n')
    print(report(body))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
