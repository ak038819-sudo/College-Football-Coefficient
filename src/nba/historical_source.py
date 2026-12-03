"""Kaggle as a historical NBA provider: credentials, acquisition, provenance.

This module ACQUIRES and DESCRIBES. It opens no database of ours, writes
nothing under `db/` or `ui/`, and builds no rating. Its whole job is to turn
one repository secret into an authenticated download, and to write down
exactly what came back: the dataset's version, when it was taken, and a
SHA-256 of every file, so that a later claim about the data can be pinned to
the bytes it was measured on.

THE SECRET IS NEVER PRINTED. The only thing this module will say about it is
its SHAPE -- "a kaggle.json object", "username:key" -- because the shape is
what a human needs in order to fix a bad secret, and the value is what must
never reach a log, a report or a commit. `redact()` exists so that output
captured from a subprocess can be filtered before it is shown, rather than
trusting that the subprocess kept quiet.

Kaggle has TWO credential schemes, and the client prefers the newer one:

1. An **access token** -- one opaque string, no username, sent as
   `Authorization: Bearer`. This is what Kaggle's settings page hands out
   now, what `KAGGLE_API_TOKEN` and `~/.kaggle/access_token` carry, and
   what `kagglesdk` tries FIRST.
2. A **legacy API key** -- the `kaggle.json` pair of username and key, sent
   as basic auth.

`read_credentials` works out which of them the secret holds without ever
echoing the value, and a single opaque string is read as an access token
rather than refused. The first version of this module refused it, on the
reasoning that Kaggle's API needs a username: that was true of the legacy
scheme only, and it is what made the first real run fail at the credential
step.
"""

from __future__ import annotations

import base64
import binascii
import hashlib
import json
import os
import shutil
import subprocess
import sys
import urllib.error
import urllib.request
import zipfile
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

DATASET = 'wyattowalsh/basketball'
API_ROOT = 'https://www.kaggle.com/api/v1'
SECRET_ENV = 'KAGGLE'
# The environment variables Kaggle's client reads, oldest convention last.
# `KAGGLE_API_TOKEN` is what this project's handoff proposed; the installed
# client may honour none of them, which is why a kaggle.json is written too.
TOKEN_ENVS = ('KAGGLE_API_TOKEN', 'KAGGLE_JSON', 'KAGGLE_CONFIG')

# A file's kind decides which auditor reads it. SQLite is detected by its
# magic bytes rather than its extension, because this dataset has shipped
# the same database as `.sqlite`, `.db` and `.sqlite3` across versions.
SQLITE_MAGIC = b'SQLite format 3\x00'


class CredentialError(RuntimeError):
    """The secret is missing or is not a shape Kaggle can authenticate."""


class AcquisitionError(RuntimeError):
    """The dataset could not be downloaded."""


# The two schemes, in the order Kaggle's own client tries them.
ACCESS_TOKEN = 'access token'
API_KEY = 'legacy API key'
# Shorter than this and it is a typo, not a token. A legacy key is 32 hex
# characters and a modern access token is longer, so the floor is well
# under both.
MIN_TOKEN_LENGTH = 16


@dataclass(frozen=True)
class Credentials:
    username: str | None
    key: str
    shape: str
    kind: str = API_KEY

    def as_kaggle_json(self) -> str:
        return json.dumps({'username': self.username, 'key': self.key})

    def auth_header(self) -> str:
        """What goes in `Authorization`, for whichever scheme this is."""
        if self.kind == ACCESS_TOKEN:
            return f'Bearer {self.key}'
        pair = f'{self.username}:{self.key}'.encode()
        return 'Basic ' + base64.b64encode(pair).decode()

    # Kept under its old name because `auth_header` is the honest one now
    # that two schemes are supported, and nothing should call this expecting
    # basic auth for an access token.
    def basic_auth(self) -> str:
        return self.auth_header()


def _from_mapping(parsed: object, shape: str) -> Credentials | None:
    if not isinstance(parsed, dict):
        return None
    # Kaggle writes `username`/`key`; some exports use `user`/`api_key`.
    username = parsed.get('username') or parsed.get('user')
    key = parsed.get('key') or parsed.get('api_key') or parsed.get('token')
    if isinstance(username, str) and isinstance(key, str):
        if username.strip() and key.strip():
            return Credentials(username.strip(), key.strip(), shape, API_KEY)
    # An object carrying only a token is the newer scheme written as JSON.
    for field in ('access_token', 'api_token', 'token', 'key'):
        value = parsed.get(field)
        if isinstance(value, str) and len(value.strip()) >= MIN_TOKEN_LENGTH:
            return Credentials(None, value.strip(),
                               f'{shape} (token only)', ACCESS_TOKEN)
    return None


def read_credentials(raw: str | None) -> Credentials:
    """Work out what the secret holds, without ever echoing it.

    Accepted: a kaggle.json object, that object base64-encoded, and
    `username:key`. Refused: anything else, including a bare key.
    """
    if raw is None or not raw.strip():
        raise CredentialError(
            f'The {SECRET_ENV} secret is empty or was not passed to this '
            'step. Set it to the contents of the kaggle.json that Kaggle '
            'gives you under Settings > API > Create New Token.')
    text = raw.strip()

    try:
        found = _from_mapping(json.loads(text), 'kaggle.json object')
    except (json.JSONDecodeError, UnicodeDecodeError):
        found = None
    if found:
        return found

    # A token pasted through a UI that mangles newlines often arrives
    # base64-encoded, so try that before giving up on JSON.
    squeezed = ''.join(text.split())
    try:
        decoded = base64.b64decode(squeezed, validate=True).decode('utf-8')
        found = _from_mapping(json.loads(decoded),
                              'base64-encoded kaggle.json object')
    except (binascii.Error, UnicodeDecodeError, ValueError):
        found = None
    if found:
        return found

    # Only now, and NOT for anything shaped like JSON: `{"username": "x"}`
    # has a colon in it and would otherwise be split into a username of
    # `{"username"` and a key of `"x"}`, authenticating as neither.
    if ':' in text and '\n' not in text and not text.startswith(('{', '[')):
        username, _, key = text.partition(':')
        if username.strip() and key.strip():
            return Credentials(username.strip(), key.strip(), 'username:key',
                               API_KEY)

    # One opaque string with no username is the ACCESS TOKEN scheme, which
    # is the one Kaggle's settings page hands out now and the one its client
    # tries first. It is read as that rather than refused.
    if len(text) >= MIN_TOKEN_LENGTH and not any(c.isspace() for c in text):
        return Credentials(None, text, 'bare access token', ACCESS_TOKEN)

    raise CredentialError(
        f'The {SECRET_ENV} secret is set but is not a shape Kaggle can '
        'authenticate. It must be an access token (one opaque string from '
        'kaggle.com/settings/api), the legacy kaggle.json object '
        '({"username": ..., "key": ...}), that object base64-encoded, or '
        f'"username:key". What is there is shorter than {MIN_TOKEN_LENGTH} '
        'characters or contains whitespace, which no token does. Its value '
        'has not been printed and will not be.')


def credentials_from_env(env: dict[str, str] | None = None) -> Credentials:
    """The secret, from whichever variable the workflow mapped it to."""
    env = os.environ if env is None else env
    for name in (SECRET_ENV, *TOKEN_ENVS):
        if env.get(name, '').strip():
            return read_credentials(env[name])
    raise CredentialError(
        'No Kaggle credential in the environment. Map the repository secret '
        f'with `{TOKEN_ENVS[0]}: ${{{{ secrets.{SECRET_ENV} }}}}`.')


def install_credentials(creds: Credentials, home: Path) -> Path:
    """Write the credential where the client looks for it, for us only.

    Which file depends on the scheme: `access_token` holds one opaque
    string, `kaggle.json` holds the legacy pair. Writing a kaggle.json for
    an access token would have the client try basic auth with a username of
    `None`.
    """
    directory = Path(home) / '.kaggle'
    directory.mkdir(parents=True, exist_ok=True)
    if creds.kind == ACCESS_TOKEN:
        path = directory / 'access_token'
        path.write_text(creds.key)
    else:
        path = directory / 'kaggle.json'
        path.write_text(creds.as_kaggle_json())
    path.chmod(0o600)
    return path


def redact(text: str, creds: Credentials | None) -> str:
    """Blank the credential out of captured output before it is shown."""
    if not text or creds is None:
        return text
    for secret in (creds.key, creds.username, creds.auth_header(),
                   creds.as_kaggle_json() if creds.username else None):
        if secret:
            text = text.replace(secret, '[redacted]')
    return text


def sha256_file(path: Path, chunk: int = 1 << 20) -> str:
    digest = hashlib.sha256()
    with open(path, 'rb') as handle:
        while True:
            block = handle.read(chunk)
            if not block:
                break
            digest.update(block)
    return digest.hexdigest()


def file_kind(path: Path) -> str:
    """What kind of file this is, by content first and name second."""
    try:
        with open(path, 'rb') as handle:
            if handle.read(len(SQLITE_MAGIC)) == SQLITE_MAGIC:
                return 'sqlite'
    except OSError:
        return 'unreadable'
    suffix = path.suffix.lower()
    return {'.csv': 'csv', '.tsv': 'csv', '.json': 'json',
            '.jsonl': 'json', '.ndjson': 'json', '.parquet': 'parquet',
            '.zip': 'zip', '.txt': 'text', '.md': 'text',
            '.sqlite': 'sqlite-named-but-not-sqlite',
            '.db': 'sqlite-named-but-not-sqlite'}.get(suffix, 'other')


def inventory(root: Path) -> list[dict]:
    """Every downloaded file, with its size, hash and kind.

    Sorted by path so that two runs of the same dataset version produce
    byte-identical inventories and a diff means the data moved.
    """
    root = Path(root)
    records = []
    for path in sorted(p for p in root.rglob('*') if p.is_file()):
        records.append({
            'path': path.relative_to(root).as_posix(),
            'bytes': path.stat().st_size,
            'sha256': sha256_file(path),
            'kind': file_kind(path),
        })
    return records


def dataset_view(slug: str, creds: Credentials, opener=None) -> dict:
    """Kaggle's own description of the dataset: version, licence, size.

    This is where the licensing audit gets its facts rather than from
    memory of what the dataset page used to say.
    """
    opener = urllib.request.urlopen if opener is None else opener
    request = urllib.request.Request(
        f'{API_ROOT}/datasets/view/{slug}',
        headers={'Authorization': creds.auth_header(),
                 'User-Agent': 'elocast-historical-audit'})
    try:
        with opener(request, timeout=60) as response:
            payload = json.loads(response.read().decode('utf-8'))
    except urllib.error.HTTPError as error:
        raise AcquisitionError(
            f'Kaggle refused the dataset description with HTTP '
            f'{error.code}. 401 or 403 means the credential is wrong or has '
            'not accepted this dataset\'s rules; 404 means the slug is '
            f'wrong ({slug}).') from None
    except (urllib.error.URLError, TimeoutError) as error:
        raise AcquisitionError(
            f'Kaggle could not be reached: {error}') from None
    return payload if isinstance(payload, dict) else {}


def provenance(view: dict) -> dict:
    """The fields of Kaggle's description that a provenance record needs."""
    def pick(*names):
        for name in names:
            value = view.get(name)
            if value not in (None, '', []):
                return value
        return None

    return {
        'title': pick('title'),
        'subtitle': pick('subtitle'),
        'owner': pick('ownerName', 'ownerUser', 'creatorName'),
        'owner_ref': pick('ownerRef'),
        'version': pick('currentVersionNumber', 'lastVersionNumber',
                        'versionNumber'),
        'last_updated': pick('lastUpdated', 'lastUpdatedNullable'),
        'total_bytes': pick('totalBytes'),
        'license': pick('licenseName', 'licenses'),
        'usability': pick('usabilityRating', 'usabilityRatingNullable'),
        'url': pick('url'),
        'download_count': pick('downloadCount'),
    }


def _run(argv: list[str], creds: Credentials, env: dict[str, str]) -> str:
    finished = subprocess.run(argv, capture_output=True, text=True, env=env,
                              check=False)
    output = redact((finished.stdout or '') + (finished.stderr or ''), creds)
    if finished.returncode != 0:
        raise AcquisitionError(
            f'`{argv[0]} {argv[1] if len(argv) > 1 else ""}` exited '
            f'{finished.returncode}:\n{output.strip()}')
    return output


def download_with_client(slug: str, dest: Path, creds: Credentials, *,
                         env: dict[str, str] | None = None,
                         client: str | None = None) -> str:
    """Download and unzip through Kaggle's own client."""
    client = client or shutil.which('kaggle')
    if not client:
        raise AcquisitionError('Kaggle\'s client is not installed.')
    env = dict(os.environ if env is None else env)
    # Belt and braces: the client reads kaggle.json, but recent versions
    # prefer these, and a client that honours neither is caught by the
    # caller falling back to the HTTP route.
    if creds.kind == ACCESS_TOKEN:
        env['KAGGLE_API_TOKEN'] = creds.key
        # A stale legacy pair in the environment would be tried after the
        # token and muddy the failure, so it is cleared.
        env.pop('KAGGLE_USERNAME', None)
        env.pop('KAGGLE_KEY', None)
    else:
        env['KAGGLE_USERNAME'] = creds.username
        env['KAGGLE_KEY'] = creds.key
        env.pop('KAGGLE_API_TOKEN', None)
    Path(dest).mkdir(parents=True, exist_ok=True)
    return _run([client, 'datasets', 'download', '-d', slug, '--unzip',
                 '--force', '-p', str(dest)], creds, env)


def download_over_http(slug: str, dest: Path, creds: Credentials,
                       opener=None) -> str:
    """Download and unzip through the API directly.

    The fallback for a client whose credential conventions have moved. Same
    endpoint the client uses, so it is not a different dataset.
    """
    opener = urllib.request.urlopen if opener is None else opener
    dest = Path(dest)
    dest.mkdir(parents=True, exist_ok=True)
    archive = dest / '_kaggle_download.zip'
    request = urllib.request.Request(
        f'{API_ROOT}/datasets/download/{slug}',
        headers={'Authorization': creds.auth_header(),
                 'User-Agent': 'elocast-historical-audit'})
    try:
        with opener(request, timeout=1800) as response, \
                open(archive, 'wb') as handle:
            shutil.copyfileobj(response, handle, length=1 << 22)
    except urllib.error.HTTPError as error:
        raise AcquisitionError(
            f'Kaggle refused the download with HTTP {error.code}.') from None
    except (urllib.error.URLError, TimeoutError, OSError) as error:
        raise AcquisitionError(f'The download failed: {error}') from None
    with zipfile.ZipFile(archive) as bundle:
        bundle.extractall(dest)
    archive.unlink()
    return f'Downloaded {slug} over HTTP into {dest}'


def acquire(slug: str, dest: Path, creds: Credentials) -> dict:
    """Get the dataset, however it can be got, and say which route worked."""
    attempts = []
    for name, route in (('kaggle client', download_with_client),
                        ('kaggle HTTP API', download_over_http)):
        try:
            route(slug, dest, creds)
        except AcquisitionError as error:
            attempts.append({'route': name, 'ok': False,
                             'detail': redact(str(error), creds)})
            continue
        attempts.append({'route': name, 'ok': True, 'detail': None})
        return {'route': name, 'attempts': attempts}
    raise AcquisitionError(
        'Neither route could download the dataset.\n'
        + '\n'.join(f"- {a['route']}: {a['detail']}" for a in attempts))


def manifest(slug: str, root: Path, *, creds: Credentials,
             view: dict | None = None, route: str | None = None,
             acquired_at: str | None = None) -> dict:
    """The record a later measurement can be pinned to."""
    files = inventory(root)
    return {
        'source': 'kaggle',
        'dataset': slug,
        'dataset_url': f'https://www.kaggle.com/datasets/{slug}',
        'acquired_at': acquired_at or datetime.now(timezone.utc).isoformat(
            timespec='seconds'),
        'acquired_via': route,
        'credential_shape': creds.shape,
        'credential_kind': creds.kind,
        'provenance': provenance(view or {}),
        'files': files,
        'file_count': len(files),
        'total_bytes': sum(record['bytes'] for record in files),
        'kinds': {kind: sum(1 for r in files if r['kind'] == kind)
                  for kind in sorted({r['kind'] for r in files})},
    }


def main(argv: list[str] | None = None) -> int:
    """Acquire the dataset and write its manifest. Prints no secret."""
    import argparse

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--dataset', default=DATASET)
    parser.add_argument('--dest', default='data/raw/nba/kaggle')
    parser.add_argument('--manifest',
                        default='reports/nba_historical/dataset_manifest.json')
    parser.add_argument('--check-credentials-only', action='store_true',
                        help='Resolve and install the credential, then stop.')
    args = parser.parse_args(argv)

    try:
        creds = credentials_from_env()
    except CredentialError as error:
        print(f'::error::{error}')
        return 2
    install_credentials(creds, Path.home())
    print(f'Credential resolved: {creds.shape}, used as a '
          f'{creds.kind}. Its value is not printed.')
    if args.check_credentials_only:
        return 0

    try:
        view = dataset_view(args.dataset, creds)
    except AcquisitionError as error:
        # A refused description is worth reporting but is not fatal: the
        # download may still work, and an audit of real files beats no audit.
        print(f'::warning::Dataset description unavailable: {error}')
        view = {}

    dest = Path(args.dest)
    if dest.exists():
        shutil.rmtree(dest)
    try:
        acquired = acquire(args.dataset, dest, creds)
    except AcquisitionError as error:
        print(f'::error::{redact(str(error), creds)}')
        return 1

    record = manifest(args.dataset, dest, creds=creds, view=view,
                      route=acquired['route'])
    out = Path(args.manifest)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(record, indent=2, sort_keys=True) + '\n')

    print(f"Acquired {args.dataset} via {record['acquired_via']}: "
          f"{record['file_count']} files, "
          f"{record['total_bytes'] / 1e9:.2f} GB.")
    for name, count in record['kinds'].items():
        print(f'  {count} {name}')
    licence = record['provenance'].get('license')
    print(f'  licence as Kaggle states it: {licence or "not stated"}')
    print(f'Manifest written to {out}')
    return 0


if __name__ == '__main__':
    sys.exit(main())
