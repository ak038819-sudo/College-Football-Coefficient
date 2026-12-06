import copy
import sqlite3

import pytest

from audit_team_identities import audit
from export_team_identities import ROOT, render
from load_games import resolve_team_name
from person_identity import resolve_team_id
from team_identity import canonical_name, registry, validate_registry


def test_every_reviewed_name_and_alias_has_one_identity():
    rows, names = registry()
    assert len(rows) == 139
    for row in rows:
        for name in [row['canonical_name'], *row['aliases']]:
            assert canonical_name(name) == row['canonical_name']
    assert canonical_name('Texas Southern Tigers') is None
    assert canonical_name('Charlotte Saints') is None
    assert canonical_name('Troy Vikings') is None


@pytest.mark.parametrize('field,value', [('aliases', ['Texas']), ('team_id', 25), ('slug', 'air-force')])
def test_registry_rejects_identity_collisions(field, value):
    rows = copy.deepcopy(registry()[0])
    rows[1][field] = value
    with pytest.raises(ValueError):
        validate_registry(rows)


def test_games_and_people_share_exact_aliases_without_changing_database_ids():
    conn = sqlite3.connect(':memory:')
    conn.executescript('CREATE TABLE teams(team_id INTEGER,team_name TEXT);'
                       'CREATE TABLE team_aliases(alias TEXT,team_name TEXT);'
                       "INSERT INTO teams VALUES (9001,'Massachusetts'),(9002,'FAU'),(9003,'Florida');")
    assert resolve_team_name(conn.cursor(), 'UMass') == 'Massachusetts'
    assert resolve_team_id(conn, 'UMass') == 9001
    assert resolve_team_id(conn, 'Florida Atlantic Owls') == 9002
    assert resolve_team_id(conn, 'Texas Southern Tigers') is None
    conn.execute("INSERT INTO team_aliases VALUES ('Florida Atlantic Owls','Florida')")
    with pytest.raises(ValueError, match='Conflicting'):
        resolve_team_id(conn, 'Florida Atlantic Owls')


def test_browser_identity_asset_is_generated_from_reviewed_registry():
    assert (ROOT / 'ui/live_teams.js').read_text() == render()


def test_all_committed_exports_have_consistent_team_identities():
    result = audit()
    assert result['counts']['supported_teams'] == 139
    assert result['counts']['roster_rows'] > 200000
    assert result['errors'] == []


def test_the_archive_only_schools_are_counted_and_evidence_backed():
    # The 150 pre-1980 schools are in every export and in no reviewed registry
    # entry. The audit has to accept exactly the ones data/reference/
    # historical_programs.csv names, and still refuse anything else.
    result = audit()
    assert result['counts']['archive_only_teams'] == 150
    assert result['counts']['supported_teams'] == 139


def test_a_school_the_evidence_file_stops_naming_becomes_an_error(tmp_path):
    # Drive the real audit with one name removed from the evidence file: the
    # export still carries that school, so the audit must say so rather than
    # pass. This is what catches a team that reached the exports with no
    # identity behind it at all.
    import audit_team_identities as mod
    full = mod.historical_programs()
    assert len(full) == 150
    thinned = tmp_path / 'historical_programs.csv'
    with thinned.open('w', encoding='utf-8', newline='') as handle:
        handle.write('team_name\n')
        for name in sorted(full.values()):
            if name != 'Princeton':
                handle.write(name + '\n')
    reference = tmp_path / 'data/reference'
    reference.mkdir(parents=True)
    (reference / 'historical_programs.csv').write_text(thinned.read_text())
    # Everything else still reads from the repository: only this file moves.
    import csv as _csv
    original = mod.historical_programs

    def thinned_programs(path=None):
        if path is not None and path.name == 'historical_programs.csv':
            return original(reference / 'historical_programs.csv')
        return original(path)

    mod.historical_programs = thinned_programs
    try:
        result = mod.audit()
    finally:
        mod.historical_programs = original
    missing = [e for e in result['errors'] if 'no identity evidence' in e]
    assert len(missing) == 1 and 'Princeton' in missing[0], result['errors'][:5]
    assert result['counts']['archive_only_teams'] == 149


def test_an_archive_school_keeps_the_slug_its_name_makes():
    import audit_team_identities as mod
    from export_dashboard_data import slugify
    programs = mod.historical_programs()
    assert 'holy cross' in programs or any(
        name == 'Holy Cross' for name in programs.values())
    import json as _json
    data = _json.loads((mod.ROOT / 'ui/dashboard_data.json').read_text())
    from team_identity import normalize as _norm
    checked = 0
    for t in data['teams']:
        name = programs.get(_norm(t['name']))
        if name is None:
            continue
        assert t['slug'] == slugify(name), t
        checked += 1
    assert checked == 150
