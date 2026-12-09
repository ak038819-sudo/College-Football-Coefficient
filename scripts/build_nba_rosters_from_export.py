#!/usr/bin/env python3
"""Write the NBA squad files from the player files already in this repo.

WHY THIS EXISTS. `src/nba/export.py` builds the squads from `db/nba.db`,
which is not in the repository: the archive is rebuilt by the refresh
workflow, and a clone has only the export the last refresh committed. So the
squads would be absent from the published site until the next refresh ran,
with the page drawing nothing on every club for a layer whose every number
is already on disk in `ui/data/nba/people/`.

This rebuilds them from those files. It is NOT a second implementation: it
unpacks the committed player payloads into exactly the shape
`people_export.build` returns and calls `people_export.rosters` on it, so
the rows, their order and their bytes are the export's own. The next refresh
regenerates the same files from the database and this script becomes
unnecessary -- it is kept because a step that produced committed data should
be reproducible by whoever reads the commit.

    python3 scripts/build_nba_rosters_from_export.py [--export ui/data/nba]

Writes `rosters/<season>.js` and rewrites the manifest's `files.rosters` and
`schema_version`. Nothing else in the manifest is touched.
"""

import argparse
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from src.nba import export, people_export, publish_gate  # noqa: E402

DEFAULT_EXPORT = ROOT / 'ui' / 'data' / 'nba'

# `window.NBA_PLAYER=(window.NBA_PLAYER||{});window.NBA_PLAYER[3975]={...};`
PLAYER_FILE = re.compile(r'window\.NBA_PLAYER\[(-?\d+)\]=(\{.*\});\s*\Z',
                         re.DOTALL)


def read_players(directory):
    """`{athlete id: payload}` out of the committed player files.

    The id comes from the ASSIGNMENT inside the file and not from the file
    name, because the name is the path the loader derives and the
    assignment is what the browser actually reads: a file whose two
    disagreed would be a file the page cannot use, and this should fail on
    it rather than quietly trust the name.
    """
    players = {}
    for path in sorted(directory.glob('*.js')):
        if path.name == 'index.js':
            continue
        found = PLAYER_FILE.search(path.read_text(encoding='utf-8'))
        if not found:
            raise ValueError(f'{path} is not a player file')
        athlete_id = int(found.group(1))
        if str(athlete_id) != path.stem:
            raise ValueError(f'{path} holds player {athlete_id}')
        players[athlete_id] = json.loads(found.group(2))
    if not players:
        raise ValueError(f'{directory} holds no player file')
    return players


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--export', default=str(DEFAULT_EXPORT))
    args = parser.parse_args(argv)
    out = Path(args.export)
    manifest_path = out / 'manifest.json'
    manifest = json.loads(manifest_path.read_text(encoding='utf-8'))
    seasons = sorted(int(one) for one in (manifest.get('seasons') or {}))
    players = read_players(out / 'people')
    squads = people_export.rosters(players, seasons)
    if not squads:
        print('No season carries a squad; nothing written.')
        return 1
    named = {}
    for season, teams in sorted(squads.items()):
        # THE EXPORT'S OWN FUNCTION, not a copy of its format string: the
        # token below is a hash of these bytes, so a difference of one
        # character here would be a URL no cache could match.
        body = people_export.roster_file(season, teams)
        path = out / 'rosters' / f'{season}.js'
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(body, encoding='utf-8')
        named[str(season)] = f'rosters/{season}.js?v={export.stamp(body)}'
    manifest.setdefault('files', {})['rosters'] = named
    manifest['schema_version'] = publish_gate.SCHEMA_VERSION
    manifest_path.write_text(
        json.dumps(manifest, separators=(',', ':'), sort_keys=True) + '\n',
        encoding='utf-8')
    reasons = publish_gate.check(manifest, root=out)
    if reasons:
        print(publish_gate.render(reasons))
        return 1
    rows = sum(len(one) for teams in squads.values() for one in teams.values())
    print(f'{len(named)} seasons, {rows} roster rows, gate PASSED.')
    return 0


if __name__ == '__main__':
    sys.exit(main())
