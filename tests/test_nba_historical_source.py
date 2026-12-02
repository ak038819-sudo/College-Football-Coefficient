import json
from pathlib import Path
from types import SimpleNamespace
import pytest
from src.nba import historical_source as source


def test_modern_and_legacy_auth_do_not_mix():
    env = source.auth_environment('modern-example', {'KAGGLE_KEY': 'stale'})
    assert env == {'KAGGLE_API_TOKEN': 'modern-example'}
    env = source.auth_environment('{"username":"u","key":"k"}', {'KAGGLE_API_TOKEN': 'stale'})
    assert env == {'KAGGLE_USERNAME': 'u', 'KAGGLE_KEY': 'k'}


@pytest.mark.parametrize('value', ['', None, '{bad-secret', '{"key":"private-value"}', '{"username":4,"key":"k"}'])
def test_invalid_auth_is_sanitized(value):
    with pytest.raises(ValueError) as error:
        source.auth_environment(value)
    assert 'private-value' not in str(error.value)
    assert 'bad-secret' not in str(error.value)


def test_failure_does_not_publish_manifest(tmp_path):
    def runner(*args, **kwargs):
        assert kwargs['stdout'] == kwargs['stderr'] == source.subprocess.DEVNULL
        return SimpleNamespace(returncode=1)
    with pytest.raises(RuntimeError, match='download/authentication failed'):
        source.acquire(tmp_path/'raw', tmp_path/'reports', 'fake-token', runner=runner,
                       metadata_fetch=lambda: {'version': 4})
    assert not (tmp_path/'reports/dataset_manifest.json').exists()


def test_pinned_acquisition_and_hashes(tmp_path, monkeypatch):
    monkeypatch.setattr(source, 'version', lambda _: 'test-client')
    def runner(args, **kwargs):
        assert 'wyattowalsh/basketball/4' in args
        (tmp_path/'raw/player.csv').write_text('id,name\n1,Example\n')
        return SimpleNamespace(returncode=0)
    manifest = source.acquire(tmp_path/'raw', tmp_path/'reports', 'fake-token',
                              runner=runner, metadata_fetch=lambda: {'version': 4})
    assert manifest['files'][0]['sha256'] == source.sha256(tmp_path/'raw/player.csv')
    assert 'fake-token' not in json.dumps(manifest)
    with pytest.raises(ValueError, match='empty raw directory'):
        source.acquire(tmp_path/'raw', tmp_path/'reports', 'fake-token')
