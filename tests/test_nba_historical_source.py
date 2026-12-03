"""Acquiring the historical dataset: the credential, the files, the record.

Every test drives the real functions. Nothing greps the module, because a
test that asserts on source text passes while the code is broken -- the
lesson this repository keeps relearning. `main()` is driven too, with the
network and the client stubbed, because an NBA module has twice reached main
with a working body and a broken entry point.

The credential tests exist for one reason above all: the secret must never
reach a log. `test_no_route_prints_the_secret` is the one that would catch a
regression there.
"""

import base64
import json
import os
import zipfile

import pytest

from src.nba import historical_source as source

USERNAME = 'elocast-bot'
KEY = 'a1b2c3d4e5f6a1b2c3d4e5f6a1b2c3d4'
KAGGLE_JSON = json.dumps({'username': USERNAME, 'key': KEY})
# What kaggle.com/settings/api hands out now: one opaque string.
TOKEN = 'kgl_pat_' + 'Zx9' * 12


# ------------------------------------------------------------- credentials

def test_reads_a_kaggle_json_object():
    creds = source.read_credentials(KAGGLE_JSON)
    assert (creds.username, creds.key) == (USERNAME, KEY)
    assert creds.shape == 'kaggle.json object'


def test_reads_a_kaggle_json_object_with_whitespace_and_newlines():
    creds = source.read_credentials('\n  ' + KAGGLE_JSON + '  \n')
    assert creds.key == KEY


def test_reads_a_base64_encoded_token():
    encoded = base64.b64encode(KAGGLE_JSON.encode()).decode()
    # Pasted through a UI that wraps long lines.
    wrapped = encoded[:20] + '\n' + encoded[20:]
    creds = source.read_credentials(wrapped)
    assert creds.key == KEY
    assert 'base64' in creds.shape


def test_reads_username_colon_key():
    creds = source.read_credentials(f'{USERNAME}:{KEY}')
    assert (creds.username, creds.key) == (USERNAME, KEY)
    assert creds.shape == 'username:key'


def test_reads_the_user_and_api_key_spelling():
    creds = source.read_credentials(
        json.dumps({'user': USERNAME, 'api_key': KEY}))
    assert (creds.username, creds.key) == (USERNAME, KEY)


@pytest.mark.parametrize('raw', ['', '   ', None])
def test_an_empty_secret_names_where_to_get_a_token(raw):
    with pytest.raises(source.CredentialError) as raised:
        source.read_credentials(raw)
    assert 'kaggle.json' in str(raised.value)


def test_one_opaque_string_is_read_as_an_access_token():
    """Kaggle's current scheme: one token, no username, sent as Bearer.

    Refusing this is what made the first real run fail at the credential
    step, so it is pinned here.
    """
    creds = source.read_credentials(TOKEN)
    assert creds.kind == source.ACCESS_TOKEN
    assert creds.username is None
    assert creds.key == TOKEN
    assert creds.shape == 'bare access token'
    assert creds.auth_header() == f'Bearer {TOKEN}'


def test_a_legacy_pair_still_authenticates_as_basic():
    creds = source.read_credentials(KAGGLE_JSON)
    assert creds.kind == source.API_KEY
    assert creds.auth_header().startswith('Basic ')


def test_an_object_carrying_only_a_token_is_the_newer_scheme():
    creds = source.read_credentials(json.dumps({'access_token': TOKEN}))
    assert creds.kind == source.ACCESS_TOKEN
    assert creds.key == TOKEN


def test_a_json_object_with_a_username_and_no_key_is_refused():
    with pytest.raises(source.CredentialError):
        source.read_credentials(json.dumps({'username': USERNAME}))


@pytest.mark.parametrize('raw', ['abc', 'short', 'two words here and more'])
def test_something_no_token_could_be_is_refused(raw):
    with pytest.raises(source.CredentialError) as raised:
        source.read_credentials(raw)
    assert 'access token' in str(raised.value)


def test_the_refusal_never_quotes_the_secret():
    with pytest.raises(source.CredentialError) as raised:
        source.read_credentials('no token at all ' + KEY)
    assert KEY not in str(raised.value)


def test_credentials_from_env_accepts_the_mapped_variable():
    creds = source.credentials_from_env({'KAGGLE_API_TOKEN': KAGGLE_JSON})
    assert creds.key == KEY


def test_credentials_from_env_prefers_the_secret_name_itself():
    creds = source.credentials_from_env({'KAGGLE': KAGGLE_JSON})
    assert creds.key == KEY


def test_credentials_from_env_says_how_to_map_the_secret():
    with pytest.raises(source.CredentialError) as raised:
        source.credentials_from_env({})
    assert 'KAGGLE_API_TOKEN' in str(raised.value)


def test_installed_kaggle_json_is_not_world_readable(tmp_path):
    creds = source.read_credentials(KAGGLE_JSON)
    path = source.install_credentials(creds, tmp_path)
    assert path.name == 'kaggle.json'
    assert json.loads(path.read_text())['key'] == KEY
    # The file holds a live credential on a shared runner.
    assert oct(path.stat().st_mode)[-3:] == '600'


def test_an_access_token_is_installed_as_access_token_not_kaggle_json(
        tmp_path):
    """A kaggle.json here would have the client try basic auth with a
    username of None."""
    creds = source.read_credentials(TOKEN)
    path = source.install_credentials(creds, tmp_path)
    assert path.name == 'access_token'
    assert path.read_text() == TOKEN
    assert not (tmp_path / '.kaggle' / 'kaggle.json').exists()
    assert oct(path.stat().st_mode)[-3:] == '600'


def test_basic_auth_is_the_pair_kaggle_expects():
    creds = source.read_credentials(KAGGLE_JSON)
    header = creds.auth_header()
    decoded = base64.b64decode(header.split()[1]).decode()
    assert decoded == f'{USERNAME}:{KEY}'


def test_redact_blanks_an_access_token_and_its_bearer_header():
    creds = source.read_credentials(TOKEN)
    cleaned = source.redact(f'sent {creds.auth_header()} with {TOKEN}', creds)
    assert TOKEN not in cleaned


def test_redact_blanks_every_form_of_the_credential():
    creds = source.read_credentials(KAGGLE_JSON)
    noisy = (f'tried {creds.basic_auth()} for {USERNAME} with key {KEY} '
             f'and body {KAGGLE_JSON}')
    cleaned = source.redact(noisy, creds)
    assert KEY not in cleaned
    assert USERNAME not in cleaned
    assert '[redacted]' in cleaned


def test_redact_is_safe_with_no_credential():
    assert source.redact('nothing to hide', None) == 'nothing to hide'


# ------------------------------------------------------------- the download

def test_download_with_client_passes_the_dataset_and_unzips(tmp_path,
                                                            monkeypatch):
    creds = source.read_credentials(KAGGLE_JSON)
    seen = {}

    class Finished:
        returncode, stdout, stderr = 0, 'downloaded', ''

    def fake_run(argv, **kwargs):
        seen['argv'] = argv
        seen['env'] = kwargs['env']
        return Finished()

    monkeypatch.setattr(source.subprocess, 'run', fake_run)
    source.download_with_client('owner/set', tmp_path / 'raw', creds,
                                client='/usr/bin/kaggle')
    assert seen['argv'][1:] == [
        'datasets', 'download', '-d', 'owner/set', '--unzip', '--force',
        '-p', str(tmp_path / 'raw')]
    # Recent clients read these in preference to kaggle.json.
    assert seen['env']['KAGGLE_USERNAME'] == USERNAME
    assert seen['env']['KAGGLE_KEY'] == KEY
    assert 'KAGGLE_API_TOKEN' not in seen['env']
    assert (tmp_path / 'raw').is_dir()


def test_download_with_client_passes_an_access_token_as_the_token(
        tmp_path, monkeypatch):
    """And clears the legacy pair, which would otherwise be tried after the
    token and muddy the failure."""
    creds = source.read_credentials(TOKEN)
    seen = {}

    class Finished:
        returncode, stdout, stderr = 0, '', ''

    monkeypatch.setattr(
        source.subprocess, 'run',
        lambda argv, **kwargs: seen.update(env=kwargs['env']) or Finished())
    monkeypatch.setattr(os, 'environ',
                        {'KAGGLE_USERNAME': 'stale', 'KAGGLE_KEY': 'stale'})
    source.download_with_client('owner/set', tmp_path, creds,
                                client='/usr/bin/kaggle')
    assert seen['env']['KAGGLE_API_TOKEN'] == TOKEN
    assert 'KAGGLE_USERNAME' not in seen['env']
    assert 'KAGGLE_KEY' not in seen['env']


def test_a_failing_client_raises_with_its_output_redacted(tmp_path,
                                                          monkeypatch):
    creds = source.read_credentials(KAGGLE_JSON)

    class Finished:
        returncode = 1
        stdout = ''
        stderr = f'401 Unauthorized for user {USERNAME} key {KEY}'

    monkeypatch.setattr(source.subprocess, 'run',
                        lambda argv, **kwargs: Finished())
    with pytest.raises(source.AcquisitionError) as raised:
        source.download_with_client('owner/set', tmp_path, creds,
                                    client='/usr/bin/kaggle')
    message = str(raised.value)
    assert '401' in message
    assert KEY not in message


def test_a_missing_client_is_an_acquisition_error(tmp_path, monkeypatch):
    creds = source.read_credentials(KAGGLE_JSON)
    monkeypatch.setattr(source.shutil, 'which', lambda name: None)
    with pytest.raises(source.AcquisitionError) as raised:
        source.download_with_client('owner/set', tmp_path, creds)
    assert 'client is not installed' in str(raised.value)


class FakeResponse:
    def __init__(self, payload: bytes):
        self._payload = payload
        self._offset = 0

    def read(self, size=-1):
        if size is None or size < 0:
            chunk, self._offset = self._payload[self._offset:], len(
                self._payload)
            return chunk
        chunk = self._payload[self._offset:self._offset + size]
        self._offset += len(chunk)
        return chunk

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


def zip_bytes(entries: dict[str, bytes]) -> bytes:
    import io
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, 'w') as bundle:
        for name, payload in entries.items():
            bundle.writestr(name, payload)
    return buffer.getvalue()


def test_download_over_http_authenticates_and_unzips(tmp_path):
    creds = source.read_credentials(KAGGLE_JSON)
    payload = zip_bytes({'nba.sqlite': b'SQLite format 3\x00rest',
                         'csv/game.csv': b'a,b\n1,2\n'})
    seen = {}

    def opener(request, timeout=None):
        seen['url'] = request.full_url
        seen['auth'] = request.get_header('Authorization')
        return FakeResponse(payload)

    source.download_over_http('owner/set', tmp_path, creds, opener=opener)
    assert seen['url'].endswith('/datasets/download/owner/set')
    assert seen['auth'] == creds.auth_header()
    assert (tmp_path / 'nba.sqlite').read_bytes().startswith(
        b'SQLite format 3\x00')
    assert (tmp_path / 'csv' / 'game.csv').exists()
    # The archive itself is not left behind to be audited as data.
    assert not (tmp_path / '_kaggle_download.zip').exists()


def test_acquire_falls_back_to_http_and_says_which_route_worked(tmp_path,
                                                                monkeypatch):
    creds = source.read_credentials(KAGGLE_JSON)

    def broken_client(*args, **kwargs):
        raise source.AcquisitionError('the client is from 2019')

    def working_http(slug, dest, creds_, opener=None):
        (dest / 'nba.sqlite').write_bytes(b'SQLite format 3\x00')
        return 'ok'

    monkeypatch.setattr(source, 'download_with_client', broken_client)
    monkeypatch.setattr(source, 'download_over_http', working_http)
    tmp_path.mkdir(exist_ok=True)
    result = source.acquire('owner/set', tmp_path, creds)
    assert result['route'] == 'kaggle HTTP API'
    assert [attempt['ok'] for attempt in result['attempts']] == [False, True]


def test_no_route_prints_the_secret(tmp_path, monkeypatch):
    """Both routes fail with the credential in their output. It must not
    survive into the exception that is printed."""
    creds = source.read_credentials(KAGGLE_JSON)

    def leaky(*args, **kwargs):
        raise source.AcquisitionError(f'403 for {USERNAME}:{KEY}')

    monkeypatch.setattr(source, 'download_with_client', leaky)
    monkeypatch.setattr(source, 'download_over_http', leaky)
    with pytest.raises(source.AcquisitionError) as raised:
        source.acquire('owner/set', tmp_path, creds)
    message = str(raised.value)
    assert KEY not in message
    assert USERNAME not in message
    assert message.count('[redacted]') >= 2


# ----------------------------------------------------- inventory and record

def test_file_kind_reads_the_magic_bytes_not_the_extension(tmp_path):
    lying = tmp_path / 'not-really.db'
    lying.write_bytes(b'id,name\n1,x\n')
    honest = tmp_path / 'basketball.unknown'
    honest.write_bytes(b'SQLite format 3\x00' + b'\x00' * 32)
    assert source.file_kind(lying) == 'sqlite-named-but-not-sqlite'
    assert source.file_kind(honest) == 'sqlite'
    table = tmp_path / 'game.csv'
    table.write_text('a,b\n')
    assert source.file_kind(table) == 'csv'


def test_inventory_hashes_every_file_and_sorts_by_path(tmp_path):
    (tmp_path / 'csv').mkdir()
    (tmp_path / 'csv' / 'game.csv').write_text('a,b\n1,2\n')
    (tmp_path / 'nba.sqlite').write_bytes(b'SQLite format 3\x00')
    records = source.inventory(tmp_path)
    assert [record['path'] for record in records] == ['csv/game.csv',
                                                      'nba.sqlite']
    assert records[0]['kind'] == 'csv'
    assert records[1]['kind'] == 'sqlite'
    assert records[0]['sha256'] == source.sha256_file(
        tmp_path / 'csv' / 'game.csv')
    assert len(records[0]['sha256']) == 64


def test_inventory_is_stable_across_runs(tmp_path):
    (tmp_path / 'a.csv').write_text('x\n')
    (tmp_path / 'b.csv').write_text('y\n')
    assert source.inventory(tmp_path) == source.inventory(tmp_path)


def test_sha256_changes_when_one_byte_changes(tmp_path):
    path = tmp_path / 'f.csv'
    path.write_text('1,2\n')
    before = source.sha256_file(path)
    path.write_text('1,3\n')
    assert source.sha256_file(path) != before


def test_provenance_takes_kaggles_own_fields():
    view = {'title': 'NBA Database', 'ownerName': 'Wyatt Walsh',
            'currentVersionNumber': 231, 'licenseName': 'CC0-1.0',
            'totalBytes': 2_500_000_000, 'lastUpdated': '2026-11-30'}
    found = source.provenance(view)
    assert found['version'] == 231
    assert found['license'] == 'CC0-1.0'
    assert found['owner'] == 'Wyatt Walsh'


def test_provenance_of_an_empty_view_is_all_nulls():
    assert set(source.provenance({}).values()) == {None}


def test_manifest_records_the_shape_not_the_secret(tmp_path):
    creds = source.read_credentials(KAGGLE_JSON)
    (tmp_path / 'nba.sqlite').write_bytes(b'SQLite format 3\x00')
    (tmp_path / 'game.csv').write_text('a\n1\n')
    record = source.manifest('owner/set', tmp_path, creds=creds,
                             view={'licenseName': 'CC0-1.0'},
                             route='kaggle client',
                             acquired_at='2026-12-03T00:00:00+00:00')
    serialized = json.dumps(record)
    assert KEY not in serialized
    assert record['credential_shape'] == 'kaggle.json object'
    assert record['credential_kind'] == source.API_KEY
    assert record['file_count'] == 2
    assert record['kinds'] == {'csv': 1, 'sqlite': 1}
    assert record['total_bytes'] == sum(
        f['bytes'] for f in record['files'])
    assert record['provenance']['license'] == 'CC0-1.0'
    assert record['dataset_url'].endswith('owner/set')


def test_dataset_view_turns_a_401_into_a_readable_refusal():
    import urllib.error

    creds = source.read_credentials(KAGGLE_JSON)

    def opener(request, timeout=None):
        raise urllib.error.HTTPError(request.full_url, 401, 'Unauthorized',
                                     {}, None)

    with pytest.raises(source.AcquisitionError) as raised:
        source.dataset_view('owner/set', creds, opener=opener)
    assert '401' in str(raised.value)
    assert KEY not in str(raised.value)


def test_dataset_view_returns_the_payload():
    creds = source.read_credentials(KAGGLE_JSON)
    body = json.dumps({'licenseName': 'CC0-1.0'}).encode()
    found = source.dataset_view(
        'owner/set', creds, opener=lambda request, timeout=None:
        FakeResponse(body))
    assert found['licenseName'] == 'CC0-1.0'


# ------------------------------------------------------------------- main()

def test_main_refuses_without_a_credential_and_writes_nothing(tmp_path,
                                                              monkeypatch,
                                                              capsys):
    monkeypatch.setattr(os, 'environ', {})
    out = tmp_path / 'manifest.json'
    code = source.main(['--dest', str(tmp_path / 'raw'),
                        '--manifest', str(out)])
    assert code == 2
    assert not out.exists()
    assert '::error::' in capsys.readouterr().out


def test_main_acquires_audits_nothing_and_writes_the_manifest(tmp_path,
                                                              monkeypatch,
                                                              capsys):
    dest = tmp_path / 'raw'
    out = tmp_path / 'reports' / 'dataset_manifest.json'
    monkeypatch.setattr(os, 'environ', {'KAGGLE_API_TOKEN': KAGGLE_JSON})
    monkeypatch.setattr(source.Path, 'home', staticmethod(lambda: tmp_path))
    monkeypatch.setattr(source, 'dataset_view',
                        lambda slug, creds: {'licenseName': 'CC0-1.0',
                                             'currentVersionNumber': 7})

    def fake_acquire(slug, destination, creds):
        destination.mkdir(parents=True, exist_ok=True)
        (destination / 'nba.sqlite').write_bytes(b'SQLite format 3\x00')
        return {'route': 'kaggle client', 'attempts': []}

    monkeypatch.setattr(source, 'acquire', fake_acquire)
    code = source.main(['--dataset', 'owner/set', '--dest', str(dest),
                        '--manifest', str(out)])
    assert code == 0
    record = json.loads(out.read_text())
    assert record['dataset'] == 'owner/set'
    assert record['acquired_via'] == 'kaggle client'
    assert record['provenance']['version'] == 7
    printed = capsys.readouterr().out
    assert KEY not in printed
    assert 'kaggle.json object' in printed
    # Nothing of ours was touched.
    assert not (tmp_path / 'db').exists()


def test_main_reports_a_failed_acquisition_as_an_error(tmp_path, monkeypatch,
                                                       capsys):
    monkeypatch.setattr(os, 'environ', {'KAGGLE': KAGGLE_JSON})
    monkeypatch.setattr(source.Path, 'home', staticmethod(lambda: tmp_path))
    monkeypatch.setattr(source, 'dataset_view', lambda slug, creds: {})

    def refuse(slug, destination, creds):
        raise source.AcquisitionError(f'403 with key {KEY}')

    monkeypatch.setattr(source, 'acquire', refuse)
    code = source.main(['--dest', str(tmp_path / 'raw'),
                        '--manifest', str(tmp_path / 'm.json')])
    assert code == 1
    printed = capsys.readouterr().out
    assert '::error::' in printed
    assert KEY not in printed


def test_main_can_check_the_credential_without_downloading(tmp_path,
                                                           monkeypatch):
    monkeypatch.setattr(os, 'environ', {'KAGGLE': KAGGLE_JSON})
    monkeypatch.setattr(source.Path, 'home', staticmethod(lambda: tmp_path))
    called = []
    monkeypatch.setattr(source, 'acquire',
                        lambda *a, **k: called.append(a) or {})
    assert source.main(['--check-credentials-only']) == 0
    assert not called
    assert (tmp_path / '.kaggle' / 'kaggle.json').exists()
