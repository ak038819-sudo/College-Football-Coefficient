"""Isolated Kaggle acquisition. Never import this from the production refresh."""
import argparse
from datetime import datetime, timezone
import hashlib
from importlib.metadata import version
import json
import os
from pathlib import Path
import subprocess
from urllib.request import urlopen

DATASET = 'wyattowalsh/basketball'
URL = 'https://www.kaggle.com/datasets/' + DATASET


def auth_environment(secret, environment=None):
    """Accept a modern token or a complete legacy kaggle.json, never log either."""
    env = dict(os.environ if environment is None else environment)
    for key in ('KAGGLE_API_TOKEN', 'KAGGLE_USERNAME', 'KAGGLE_KEY'):
        env.pop(key, None)
    secret = (secret or '').strip()
    if not secret:
        raise ValueError('KAGGLE repository secret is missing')
    if secret.startswith('{'):
        try:
            credentials = json.loads(secret)
            username, key = credentials['username'], credentials['key']
            if not all(isinstance(v, str) and v.strip() for v in (username, key)):
                raise ValueError()
        except (ValueError, KeyError, TypeError):
            raise ValueError('Legacy KAGGLE credentials must contain username and key') from None
        env.update(KAGGLE_USERNAME=username, KAGGLE_KEY=key)
    else:
        env['KAGGLE_API_TOKEN'] = secret
    return env


def sha256(path):
    with Path(path).open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def inventory(root):
    return [{'path': str(p.relative_to(root)), 'size_bytes': p.stat().st_size,
             'format': p.suffix.lower().lstrip('.') or 'unknown', 'sha256': sha256(p)}
            for p in sorted(Path(root).rglob('*')) if p.is_file()]


def public_metadata():
    with urlopen('https://www.kaggle.com/api/v1/datasets/view/' + DATASET,
                 timeout=90) as response:
        value = json.load(response)
    number = value.get('currentVersionNumber') or value.get('current_version_number')
    if not isinstance(number, int) or isinstance(number, bool) or number < 1:
        raise ValueError('Kaggle metadata lacks a valid dataset version; refusing unpinned download')
    return {'version': number, 'title': value.get('title'),
            'last_updated': value.get('lastUpdated'),
            'license_name': value.get('licenseName'),
            'description': value.get('description'),
            'provenance_url': URL}


def acquire(raw, reports, secret, *, runner=subprocess.run, metadata_fetch=public_metadata):
    raw, reports = Path(raw), Path(reports)
    reports.mkdir(parents=True, exist_ok=True)
    if raw.exists() and any(raw.iterdir()):
        raise ValueError('Acquisition requires an empty raw directory; use a new run directory')
    def stage(name):
        (reports / 'acquisition_status.json').write_text(json.dumps({'status': 'in_progress', 'phase': name}))
        print('Acquisition phase: ' + name, flush=True)
    stage('credentials_format')
    env = auth_environment(secret)
    raw.mkdir(parents=True, exist_ok=True)
    stage('public_metadata')
    metadata = metadata_fetch()
    (reports / 'source_metadata.json').write_text(json.dumps(metadata, indent=2))
    stage('authenticated_download')
    # Both outputs are suppressed: third-party errors can contain credentials.
    result = runner(['kaggle', 'datasets', 'download', '-d',
                     f"{DATASET}/{metadata['version']}", '--unzip', '-p', str(raw)],
                    env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                    timeout=5400, check=False)
    if result.returncode:
        raise RuntimeError('Kaggle download/authentication failed; verify secret format and dataset access')
    stage('source_inventory')
    files = inventory(raw)
    if not files:
        raise RuntimeError('Kaggle returned no source files')
    manifest = {'dataset': DATASET, 'source_url': URL,
                'acquired_at': datetime.now(timezone.utc).isoformat(),
                'kaggle_client_version': version('kaggle'),
                'metadata': metadata, 'files': files,
                'production_writes': False}
    (reports / 'dataset_manifest.json').write_text(json.dumps(manifest, indent=2) + '\n')
    return manifest


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--raw', default='data/raw/nba/kaggle')
    parser.add_argument('--out', default='reports/nba_historical')
    args = parser.parse_args()
    try:
        acquire(args.raw, args.out, os.environ.get('KAGGLE_API_TOKEN'))
    except Exception as error:
        # No exception repr/traceback: SDK or HTTP errors may expose authentication.
        Path(args.out).mkdir(parents=True, exist_ok=True)
        status_path = Path(args.out) / 'acquisition_status.json'
        status = json.loads(status_path.read_text()) if status_path.exists() else {}
        status.update(status='failed', error_type=type(error).__name__)
        if isinstance(getattr(error, 'code', None), int):
            status['http_status'] = error.code
        status_path.write_text(json.dumps(status))
        print(json.dumps(status), flush=True)
        raise SystemExit('Historical acquisition failed. See acquisition_status.json; credentials withheld.') from None


if __name__ == '__main__':
    main()
