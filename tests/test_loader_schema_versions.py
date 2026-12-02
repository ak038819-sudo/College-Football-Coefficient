"""The page's schema list and the gate's, which must not drift apart.

WHY THIS EXISTS. `src/nba/publish_gate.py` says which schema versions the
export may be written at and `ui/nba_loader.js` says which ones a reader can
draw. Bumping one and not the other publishes an export that every page
REFUSES: the NBA page went blank on main exactly that way, showing "this
page does not understand export schema 6" over a perfectly good archive.

A comment in the loader already warned about it, which is the point -- a
comment cannot fail a build. This compares the two declarations, so the next
bump cannot ship half-done. It is not a test of behaviour by text: the two
lists ARE the contract, one written in Python and one in JavaScript, and
there is no other way to put them side by side.
"""

import re
from pathlib import Path

import pytest

from src.nba import publish_gate as nba_gate
from src.nfl import publish_gate as nfl_gate
from src.ncaambb import publish_gate as cbb_gate

ROOT = Path(__file__).resolve().parents[1]
LEAGUES = (
    ('nba', nba_gate, ROOT / 'ui' / 'nba_loader.js'),
    ('nfl', nfl_gate, ROOT / 'ui' / 'nfl_loader.js'),
    ('ncaambb', cbb_gate, ROOT / 'ui' / 'ncaambb_loader.js'),
)
DECLARATION = re.compile(
    r'var\s+SUPPORTED_SCHEMA_VERSIONS\s*=\s*\[([^\]]*)\]')


def loader_versions(path):
    found = DECLARATION.search(path.read_text(encoding='utf-8'))
    assert found, f'{path.name} declares no SUPPORTED_SCHEMA_VERSIONS'
    return tuple(int(one) for one in found.group(1).replace(' ', '').split(',')
                 if one)


@pytest.mark.parametrize('league, gate, loader', LEAGUES,
                         ids=[one[0] for one in LEAGUES])
def test_the_page_draws_every_version_the_gate_will_publish(league, gate,
                                                            loader):
    # The newest matters most: refuse it and the page blanks for everyone
    # the moment the next refresh lands. The older ones matter too, for the
    # reader served this script before that refresh.
    assert loader_versions(loader) == tuple(gate.SUPPORTED_SCHEMA_VERSIONS), (
        f'{loader.name} and src/{league}/publish_gate.py disagree about '
        'which schema versions exist')


@pytest.mark.parametrize('league, gate, loader', LEAGUES,
                         ids=[one[0] for one in LEAGUES])
def test_the_version_being_written_is_one_the_page_can_draw(league, gate,
                                                            loader):
    assert gate.SCHEMA_VERSION in loader_versions(loader)
