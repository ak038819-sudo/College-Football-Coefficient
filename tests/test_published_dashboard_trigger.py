"""The published-page check must not race the deploy it is checking.

`verify-published-dashboard.yml` triggered on `push: branches: [main]`, so it
started in the same minute as `ci-and-deploy.yml` and fetched the page Pages
was still serving -- the PREVIOUS one -- then compared its stylesheet stamps
with the commit that had just merged. It went red on PR #291 (which added a
stylesheet) and PR #293 (which changed one), and passed both times when
dispatched by hand after Pages had finished. That is the signature of a race.

A check that is red on a good deploy teaches everyone to ignore it, which is
the same failure mode as the feature-name greps this check replaced: see
tests/test_published_dashboard_markers.py.
"""
from __future__ import annotations

from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
WORKFLOW = ROOT / '.github' / 'workflows' / 'verify-published-dashboard.yml'


@pytest.fixture(scope='module')
def workflow():
    # `on` is YAML's boolean true, which is why this is not a plain lookup.
    loaded = yaml.safe_load(WORKFLOW.read_text(encoding='utf-8'))
    loaded['triggers'] = loaded.get('on', loaded.get(True))
    return loaded


@pytest.fixture(scope='module')
def job(workflow):
    return workflow['jobs']['verify-public-pages']


def test_it_does_not_start_on_a_push(workflow):
    assert 'push' not in workflow['triggers'], (
        'a push to main starts the deploy; this check cannot be true until '
        'that deploy has finished publishing')


def test_it_starts_when_pages_has_published(workflow):
    assert 'deployment_status' in workflow['triggers']
    assert 'workflow_dispatch' in workflow['triggers'], (
        'running it by hand is how the race was diagnosed twice')


def test_it_runs_only_for_a_successful_pages_publish(job):
    guard = ' '.join(str(job.get('if', '')).split())
    assert "deployment_status.state == 'success'" in guard, (
        'a deployment_status fires for pending and failure too')
    assert "deployment.environment == 'github-pages'" in guard, (
        'and for every other environment the repository ever deploys to')
    assert "github.event_name != 'deployment_status'" in guard, (
        'a manual dispatch carries no deployment and must still run')


def test_it_reads_the_tree_that_was_published(job):
    checkout = job['steps'][0]
    assert str(checkout['uses']).startswith('actions/checkout')
    assert checkout['with']['ref'] == '${{ github.event.deployment.sha }}', (
        'it must compare the published page with the commit Pages built, not '
        'with the branch head, which a [skip ci] data commit has often moved '
        'past already')


@pytest.mark.parametrize('step_name', [
    'Upload fetched public-site evidence',
    'Post published-file diagnosis to existing pipeline alert',
])
def test_the_noise_is_kept_to_failures(job, step_name):
    step = next(s for s in job['steps'] if s.get('name') == step_name)
    assert step.get('if') == 'failure()', (
        'this fired on every push to main, which was a few a day because the '
        'data refreshes commit [skip ci]. Pages deploys hourly in season, so '
        'on the new trigger always() is an artifact and an issue comment an '
        'hour on a check that passed')
