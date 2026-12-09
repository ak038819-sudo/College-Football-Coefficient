"""The squads: a club's roster for one season, with Elo and a slash line.

WHAT THESE GUARD. The rows are POSITIONAL and the page reads them by
position, so the order of the columns is the contract and every test here
pins it to literals rather than to the constants it is checking -- an
assertion written as `row[ROSTER_COUNTS.index('points')]` survives a
reordering of ROSTER_COUNTS, which is the one thing it should catch.

The second contract is cross-language: `ui/nba_app.js` unpacks these rows,
so its own list of counted columns is compared with the Python one here.
Two lists that say the same thing in two languages cannot be kept in step
by a comment.
"""

import json
import re
import sqlite3
from pathlib import Path

import pytest

from src.nba import export, people_export, publish_gate

ROOT = Path(__file__).resolve().parents[1]
APP = ROOT / 'ui' / 'nba_app.js'

REGULAR = people_export.SEASON_TYPES.index('regular')
POSTSEASON = people_export.SEASON_TYPES.index('postseason')


def counts(points=100, rebounds=50, assists=25, **extra):
    """The sixteen counted columns a season row carries, in COUNTS order."""
    values = dict(points=points, rebounds=rebounds, offensive_rebounds=10,
                  defensive_rebounds=40, assists=assists, steals=20,
                  blocks=5, turnovers=30, fouls=40, field_goals_made=40,
                  field_goals_attempted=90, threes_made=12,
                  threes_attempted=35, free_throws_made=8,
                  free_throws_attempted=10, plus_minus=-7)
    values.update(extra)
    return [values[name] for name in people_export.COUNTS]


def season(year=2026, kind=REGULAR, team=18, games=70, starts=68,
           minutes=2400, **extra):
    """One `season_row`, as `people_export.season_row` writes it."""
    return ([year, kind, team, games, starts, minutes]
            + counts(**extra) + [games, 1])


def rating(year=2026, elo=1733.4, status='rated'):
    """One `rating_row`, as `people_export.rating_row` writes it."""
    return [year, elo, 9.3, 8.14, 1.17, 2262.0, 60, 4500.0, status]


def player(name='LeBron James', position='SF', jersey='23', seasons=None,
           ratings=None):
    payload = {'b': {'n': name, 'pa': position, 'j': jersey},
               's': seasons if seasons is not None else [season()]}
    if ratings:
        payload['r'] = ratings
    return payload


class TestARosterRow:
    def test_it_carries_the_columns_the_page_reads_by_position(self):
        row = people_export.roster_row(
            1966, player()['b'], season(points=1750, rebounds=560,
                                       assists=520, field_goals_made=350,
                                       field_goals_attempted=800,
                                       threes_made=60, threes_attempted=190,
                                       free_throws_made=140,
                                       free_throws_attempted=180),
            rating())
        # Pinned to literals in ONE place, so a column inserted anywhere in
        # the row fails here instead of shifting every number silently.
        assert row == [1966, 'LeBron James', 'SF', '23', 70, 68, 2400,
                       1750, 560, 520, 350, 800, 60, 190, 140, 180,
                       1733.4, 0]

    def test_the_minutes_sit_where_the_page_looks_for_them(self):
        row = people_export.roster_row(1, player()['b'], season(minutes=999),
                                       None)
        assert row[people_export.ROSTER_MINUTES] == 999

    def test_a_man_with_no_rating_has_no_elo_and_no_status(self):
        row = people_export.roster_row(1, player()['b'], season(), None)
        # NOT 1500 and NOT 'rated'. A man the replay never reached is not a
        # man measured at exactly average, and the page draws a dash.
        assert row[-2:] == [None, None]

    def test_a_provisional_rating_says_so(self):
        row = people_export.roster_row(
            1, player()['b'], season(), rating(status='provisional'))
        assert row[-1] == people_export.ROSTER_STATUSES.index('provisional')
        assert row[-1] == 1

    def test_a_status_the_export_does_not_know_is_not_invented(self):
        row = people_export.roster_row(1, player()['b'], season(),
                                       rating(status='unavailable'))
        assert row[-1] is None

    def test_an_absent_count_stays_absent(self):
        row = people_export.roster_row(
            1, player()['b'], season(assists=None), rating())
        # Index 9 is the assists. None, not 0: the feed recorded nothing,
        # and a zero there would be a measurement nobody took.
        assert row[9] is None

    def test_a_man_with_no_profile_still_has_a_row(self):
        row = people_export.roster_row(1, {}, season(), None)
        assert row[:4] == [1, None, None, None]


class TestASquad:
    def test_it_is_keyed_by_the_club_the_season_names(self):
        built = people_export.rosters({1966: player()})
        assert built == {2026: {'18': [people_export.roster_row(
            1966, player()['b'], season(), None)]}}

    def test_only_the_regular_season_is_a_squad(self):
        built = people_export.rosters({1966: player(seasons=[
            season(kind=REGULAR), season(kind=POSTSEASON, team=24)])})
        # A postseason line would list only the men who reached it, and
        # adding the two would count a man's games twice.
        assert sorted(built[2026]) == ['18']

    def test_a_season_the_export_does_not_write_is_left_out(self):
        built = people_export.rosters(
            {1966: player(seasons=[season(year=2025), season(year=2026)])},
            seasons=[2026])
        assert sorted(built) == [2026]

    def test_every_season_is_kept_when_none_is_named(self):
        built = people_export.rosters(
            {1966: player(seasons=[season(year=2025), season(year=2026)])})
        assert sorted(built) == [2025, 2026]

    def test_a_line_with_no_club_is_not_a_roster_row(self):
        built = people_export.rosters({1966: player(seasons=[
            season(team=None), season(team=18)])})
        assert sorted(built[2026]) == ['18']
        assert len(built[2026]['18']) == 1

    def test_the_rating_joined_is_the_one_for_that_season(self):
        built = people_export.rosters({1966: player(
            seasons=[season(year=2025, team=18), season(year=2026, team=18)],
            ratings=[rating(2025, 1600.0), rating(2026, 1700.0)])})
        assert built[2025]['18'][0][-2] == 1600.0
        assert built[2026]['18'][0][-2] == 1700.0

    def test_it_is_ordered_by_floor_time(self):
        # LOPSIDED ON PURPOSE: the man with the most minutes has the fewest
        # points, the highest id and the last name alphabetically, so this
        # order can only have come from the minutes.
        squad = people_export.rosters({
            9: player(name='Aaron Aaronson',
                      seasons=[season(minutes=100, points=3000)]),
            1: player(name='Zeke Zephyr',
                      seasons=[season(minutes=3000, points=100)]),
        })[2026]['18']
        assert [row[1] for row in squad] == ['Zeke Zephyr', 'Aaron Aaronson']

    def test_a_tie_on_minutes_is_broken_by_the_name(self):
        squad = people_export.rosters({
            9: player(name='Bravo', seasons=[season(minutes=500)]),
            1: player(name='Alpha', seasons=[season(minutes=500)]),
        })[2026]['18']
        assert [row[1] for row in squad] == ['Alpha', 'Bravo']

    def test_a_man_with_no_minutes_recorded_sorts_last(self):
        squad = people_export.rosters({
            1: player(name='Unmeasured', seasons=[season(minutes=None)]),
            2: player(name='Measured', seasons=[season(minutes=1)]),
        })[2026]['18']
        # NOT as zero minutes, which would still be a number: he is sorted
        # behind every man the archive has a measurement for.
        assert [row[1] for row in squad] == ['Measured', 'Unmeasured']

    def test_no_player_is_no_squad(self):
        assert people_export.rosters({}) == {}
        assert people_export.rosters(None) == {}


class TestTheFile:
    def test_it_assigns_the_season_the_page_asks_for(self):
        text = people_export.roster_file(2026, {'18': []})
        assert text.startswith('window.NBA_ROSTERS=(window.NBA_ROSTERS||{});')
        assert 'window.NBA_ROSTERS[2026]=' in text
        assert text.endswith(';\n')

    def test_the_body_is_the_season_and_its_clubs(self):
        body = json.loads(people_export.roster_body(2026, {'18': [[1]]}))
        assert body == {'season': 2026, 'teams': {'18': [[1]]}}

    def test_the_same_squad_is_the_same_bytes(self):
        # The cache token is a hash of these bytes and two writers produce
        # them, so the same squad must be byte-identical or the manifest
        # names a URL no cache can match.
        one = people_export.roster_file(2026, {'18': [[1, 'A']]})
        two = people_export.roster_file(2026, {'18': [[1, 'A']]})
        assert one == two
        assert export.stamp(one) == export.stamp(two)


class TestTheContractWithThePage:
    """`ui/nba_app.js` unpacks these rows. Its list and this one are one
    contract written twice, and a comment cannot fail a build."""

    def test_the_page_reads_the_counted_columns_in_this_order(self):
        found = re.search(
            r'var ROSTER_COUNTS = \[(.*?)\];',
            APP.read_text(encoding='utf-8'), re.DOTALL)
        assert found, 'ui/nba_app.js declares no ROSTER_COUNTS'
        names = tuple(re.findall(r"'([a-z_]+)'", found.group(1)))
        assert names == people_export.ROSTER_COUNTS

    def test_the_page_names_the_statuses_in_this_order(self):
        found = re.search(
            r'var ROSTER_STATUSES = \[(.*?)\];',
            APP.read_text(encoding='utf-8'), re.DOTALL)
        assert found, 'ui/nba_app.js declares no ROSTER_STATUSES'
        names = tuple(re.findall(r"'([a-z]+)'", found.group(1)))
        assert names == people_export.ROSTER_STATUSES

    def test_the_page_starts_the_counts_where_the_export_puts_them(self):
        # Four identifying columns, then the three figures a season line
        # opens with: the counts begin at seven on both sides.
        source = APP.read_text(encoding='utf-8')
        assert 'out[name] = row[7 + index];' in source
        assert len(people_export.roster_row(1, {}, season(), None)) == (
            7 + len(people_export.ROSTER_COUNTS) + 2)


class TestTheGate:
    def test_the_schema_the_export_writes_is_the_one_the_squads_need(self):
        # Pinned to a LITERAL: `== SCHEMA_VERSION` would survive any bump.
        assert publish_gate.SCHEMA_VERSION == 8
        assert 8 in publish_gate.SUPPORTED_SCHEMA_VERSIONS

    def test_a_named_squad_file_that_is_not_on_disk_is_refused(self, tmp_path):
        manifest = dict(schema_version=8, sport='nba',
                        files=dict(rosters={'2026': 'rosters/2026.js?v=abc'}))
        reasons = publish_gate.check_files(manifest, tmp_path)
        assert reasons == ['the manifest names rosters/2026.js?v=abc, which '
                           'is not on disk']

    def test_an_empty_squad_file_is_refused(self, tmp_path):
        (tmp_path / 'rosters').mkdir()
        (tmp_path / 'rosters' / '2026.js').write_text('')
        manifest = dict(schema_version=8, sport='nba',
                        files=dict(rosters={'2026': 'rosters/2026.js?v=abc'}))
        assert publish_gate.check_files(manifest, tmp_path) == [
            'rosters/2026.js?v=abc is on disk but empty']

    def test_a_squad_file_on_disk_passes(self, tmp_path):
        (tmp_path / 'rosters').mkdir()
        (tmp_path / 'rosters' / '2026.js').write_text(
            people_export.roster_file(2026, {'18': [[1]]}))
        manifest = dict(schema_version=8, sport='nba',
                        files=dict(rosters={'2026': 'rosters/2026.js?v=abc'}))
        assert publish_gate.check_files(manifest, tmp_path) == []

    def test_the_cache_tokens_of_the_game_layer_are_not_read_as_paths(self):
        # `files.games` and `files.people` are dicts too, and their strings
        # are tokens and month names. Walking them would refuse every real
        # export with "the manifest names 2025-12, which is not on disk".
        manifest = dict(
            schema_version=8, sport='nba',
            files=dict(games=dict(seasons={'2026': dict(v='abcdef0123',
                                                        months=['2025-12'])}),
                       people=dict(index='people/index.js?v=abc', v='abc',
                                   count=1)))
        # Nothing is refused: no month name and no cache token is treated
        # as a path. Only `rosters` is walked, because only its values are
        # paths.
        assert publish_gate.check_files(manifest, Path('.')) == []


class TestTheCommittedExport:
    """The squad files this repository actually publishes."""

    @pytest.fixture
    def manifest(self):
        path = ROOT / 'ui' / 'data' / 'nba' / 'manifest.json'
        return json.loads(path.read_text(encoding='utf-8'))

    def test_every_season_with_a_payload_has_a_squad_file(self, manifest):
        named = manifest['files'].get('rosters') or {}
        assert sorted(named) == sorted(manifest['seasons'])

    def test_the_gate_passes_the_committed_export(self, manifest):
        root = ROOT / 'ui' / 'data' / 'nba'
        assert publish_gate.check_files(manifest, root) == []

    def test_a_squad_file_names_its_own_season_and_its_clubs(self, manifest):
        root = ROOT / 'ui' / 'data' / 'nba'
        season_year = max(int(one) for one in manifest['seasons'])
        url = manifest['files']['rosters'][str(season_year)]
        text = (root / url.split('?', 1)[0]).read_text(encoding='utf-8')
        assert export.stamp(text) == url.split('?v=', 1)[1]
        body = json.loads(text.split('=', 2)[2].rstrip().rstrip(';'))
        assert body['season'] == season_year
        # The league is a fixed size, which is why this gate's team check is
        # an equality: a squad file short of a club is a club page drawing
        # nothing.
        assert len(body['teams']) == publish_gate.expected_teams(season_year)
        for squad in body['teams'].values():
            assert squad
            for row in squad:
                assert len(row) == 7 + len(people_export.ROSTER_COUNTS) + 2


class TestTheDatabasePath:
    """The export's own route, from a database rather than from disk."""

    def test_the_write_puts_a_squad_file_where_the_manifest_says(self,
                                                                 tmp_path):
        squads = {2026: {'18': [people_export.roster_row(
            1966, player()['b'], season(), rating())]}}
        manifest = dict(schema_version=8, sport='nba', sport_label='NBA',
                        generated_at='2026-12-09T00:00:00Z',
                        model={}, coverage=[], latest_season=2026,
                        seasons={}, files={})
        written = export.write(
            manifest, {}, {}, None, tmp_path / 'out',
            gate=lambda one, root=None: [], rosters=squads)
        url = written['files']['rosters']['2026']
        path = tmp_path / 'out' / url.split('?', 1)[0]
        assert path.exists()
        assert export.stamp(path.read_text(encoding='utf-8')) == \
            url.split('?v=', 1)[1]
        # And the browser can actually read it: one assignment, one season.
        text = path.read_text(encoding='utf-8')
        assert 'window.NBA_ROSTERS[2026]=' in text

    def test_no_squad_leaves_the_manifest_without_the_entry(self, tmp_path):
        manifest = dict(schema_version=8, sport='nba', sport_label='NBA',
                        generated_at='2026-12-09T00:00:00Z', model={},
                        coverage=[], latest_season=2026, seasons={}, files={})
        written = export.write(manifest, {}, {}, None, tmp_path / 'out',
                               gate=lambda one, root=None: [])
        # ABSENT, not an empty map: the page learns the layer is missing
        # from the entry not being there.
        assert 'rosters' not in written['files']
        assert not (tmp_path / 'out' / 'rosters').exists()
