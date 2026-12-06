"""The basketball play layer: what it keeps, what it refuses, what it joins on.

Three things are worth a test here and they are all failure modes that would
look like data. A reduction that tolerates a missing field writes a column of
nulls and calls it a play. A collection that treats a failed request as a game
without possessions reports an archive as complete when it is not. And a play
whose side or player cannot be resolved must stay visible, because silently
dropping it deletes every play of a game against an opponent outside Division
I.
"""
from __future__ import annotations

import gzip
import json
import sqlite3
import urllib.error

import pytest

from src.ncaambb import espn_plays, espn_source
from src.ncaambb.store import (SCHEMA_VERSION, espn_event_ids, espn_pairs,
                               migrate, set_espn_event_ids, teams_by_espn_id,
                               upsert_plays)

PLAY_TEXT = 'Zephyr Quicksilver made Jump Shot'


def play(sequence=1, *, athlete='4433176', team='2305', coordinate=True,
         scoring=True, shooting=True, drop=None):
    body = {
        'id': f'4018175270000{sequence}',
        'sequenceNumber': str(sequence),
        'type': {'id': '92', 'text': 'JumpShot'},
        'text': PLAY_TEXT,
        'awayScore': 10,
        'homeScore': 12,
        'period': {'number': 1, 'displayValue': '1st Half'},
        'clock': {'displayValue': '12:04'},
        'scoringPlay': scoring,
        'shootingPlay': shooting,
        'scoreValue': 2,
        'pointsAttempted': 2,
        'team': {'id': team},
        'participants': ([{'athlete': {'id': athlete}}] if athlete else []),
        'wallclock': '2026-11-04T01:12:00Z',
    }
    if coordinate:
        body['coordinate'] = {'x': 25, 'y': 7}
    if drop:
        body.pop(drop, None)
    return body


def summary(*, plays=3, completed=True, state='post', **kwargs):
    return {
        'header': {
            'id': '401817527',
            'competitions': [{
                'status': {'type': {'state': state, 'completed': completed}},
            }],
        },
        'plays': [play(index + 1, **kwargs) for index in range(plays)],
    }


@pytest.fixture()
def database(tmp_path):
    connection = sqlite3.connect(tmp_path / 'cbb.db')
    connection.row_factory = sqlite3.Row
    connection.execute('PRAGMA foreign_keys = ON')
    from src.ncaambb import store
    sql = store.SCHEMA_SQL.read_text(encoding='utf-8')
    connection.executescript(sql)
    connection.execute('INSERT INTO schema_version (version) VALUES (?)',
                       (SCHEMA_VERSION,))
    for key, provider_id, logo in (('ncaambb:cbbd:team:342', 342, 2305),
                                  ('ncaambb:cbbd:team:8', 8, 44)):
        connection.execute(
            'INSERT INTO team (team_key, provider_id, school, logo_id)'
            ' VALUES (?, ?, ?, ?)', (key, provider_id, f'School {provider_id}',
                                     logo))
    connection.execute(
        'INSERT INTO game (game_key, provider_id, season, season_label,'
        ' season_type, status, start_date, start_date_utc, playing_date,'
        ' home_team_key, away_team_key, espn_event_id, rateable,'
        ' division_one, exclusions) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,'
        ' ?, ?, ?, ?)',
        ('ncaambb:cbbd:game:209753', 209753, 2027, '2026-27', 'regular',
         'final', '2025-11-04T01:00:00.000Z', '2025-11-04', '2025-11-03',
         'ncaambb:cbbd:team:342', 'ncaambb:cbbd:team:8', 401817527, 1, 1,
         '[]'))
    connection.commit()
    return connection


class TestTheContractFailsLoudly:
    @pytest.mark.parametrize('field', ['period', 'clock', 'type',
                                       'sequenceNumber'])
    def test_a_play_missing_a_field_it_reduces_is_refused(self, field):
        with pytest.raises(espn_source.PlayShapeError) as raised:
            espn_source.reduce_summary(summary(drop=field))
        assert field in str(raised.value)

    def test_a_final_game_with_no_plays_is_a_fault_not_an_empty_game(self):
        with pytest.raises(espn_source.PlayShapeError) as raised:
            espn_source.reduce_summary(summary(plays=0), event_id=401817527)
        assert 'feed fault' in str(raised.value)

    def test_an_unplayed_game_with_no_plays_is_fine(self):
        reduced = espn_source.reduce_summary(
            summary(plays=0, completed=False, state='pre'))
        assert reduced['counts']['plays'] == 0
        assert reduced['completed'] is False

    def test_a_field_the_feed_has_never_sent_before_is_reported(self):
        payload = summary(plays=1)
        payload['plays'][0]['expectedPoints'] = 1.12
        reduced = espn_source.reduce_summary(payload)
        assert reduced['unknown_play_keys'] == ['expectedPoints'], (
            'an undocumented feed changing shape has to announce itself')


class TestWhatIsKeptOfAPlay:
    def test_the_athlete_and_the_shot_location_survive(self):
        reduced = espn_source.reduce_summary(summary(plays=2))
        first = dict(zip(espn_source.PLAY_FIELDS, reduced['plays'][0]))
        assert first['athlete_ids'] == [4433176]
        assert (first['x'], first['y']) == (25, 7)
        assert first['clock_seconds'] == 724
        assert first['period'] == 1
        assert first['team_id'] == 2305
        assert first['scoring'] == 1 and first['shooting'] == 1
        assert first['score_value'] == 2
        assert reduced['type_names'] == {92: 'JumpShot'}

    def test_espns_prose_is_not_kept(self):
        reduced = espn_source.reduce_summary(summary())
        assert PLAY_TEXT not in json.dumps(reduced), (
            "the description is ESPN's editorial copy, the bulkiest field in "
            'the feed, and nothing computed here reads it')

    @pytest.mark.parametrize('value', ['', 'unknown', '--', None])
    def test_an_unreadable_clock_is_none_and_never_zero(self, value):
        payload = summary(plays=1)
        payload['plays'][0]['clock'] = {'displayValue': value}
        reduced = espn_source.reduce_summary(payload)
        assert reduced['plays'][0][2] is None, (
            'a clock read as 0 puts a play at the end of a period it '
            'happened in the middle of')

    def test_a_clock_in_the_last_minute_keeps_its_fraction(self):
        payload = summary(plays=1)
        payload['plays'][0]['clock'] = {'displayValue': '0:48.5'}
        reduced = espn_source.reduce_summary(payload)
        assert reduced['plays'][0][2] == 48

    def test_espns_placeholder_coordinate_is_not_a_shot_location(self):
        """The first real run called 100% of plays located, free throws
        and substitutions included, because ESPN sends a sentinel far off
        the court for a play that has no location."""
        payload = summary(plays=2)
        payload['plays'][0]['coordinate'] = {'x': -214748365, 'y': -214748365}
        payload['plays'][0]['shootingPlay'] = False
        reduced = espn_source.reduce_summary(payload)
        first = dict(zip(espn_source.PLAY_FIELDS, reduced['plays'][0]))
        assert (first['x'], first['y']) == (None, None)
        assert reduced['counts']['placeholder_coordinate'] == 1
        assert reduced['counts']['with_coordinate'] == 1, (
            'only the real location counts')
        assert reduced['counts']['shots_with_coordinate'] == 1
        assert reduced['counts']['shooting'] == 1

    def test_the_located_share_is_reported_against_the_shots(self):
        """A rebound can carry a location; it is not a shot attempt."""
        payload = summary(plays=2)
        payload['plays'][1]['shootingPlay'] = False
        payload['plays'][1]['coordinate'] = {'x': 4, 'y': 11}
        counts = espn_source.reduce_summary(payload)['counts']
        assert counts['with_coordinate'] == 2
        assert counts['shooting'] == 1
        assert counts['shots_with_coordinate'] == 1, (
            'the share of shots with a location cannot be measured over '
            'plays that are not shots')

    def test_a_location_on_the_court_survives_unchanged(self):
        payload = summary(plays=1)
        payload['plays'][0]['coordinate'] = {'x': -3, 'y': 24}
        reduced = espn_source.reduce_summary(payload)
        assert reduced['plays'][0][12:] == [-3, 24]
        assert reduced['counts']['placeholder_coordinate'] == 0

    def test_a_play_naming_nobody_is_kept_with_an_empty_list(self):
        reduced = espn_source.reduce_summary(summary(plays=1, athlete=None))
        assert reduced['plays'][0][4] == []
        assert reduced['counts']['with_athlete'] == 0


class TestTheJoinIsTheProvidersOwnId:
    def test_source_ids_become_event_ids(self, database):
        written = set_espn_event_ids(database, [(209753, 401817528)])
        assert written == 1
        assert espn_event_ids(database, 2027) == {
            401817528: 'ncaambb:cbbd:game:209753'}

    def test_a_game_with_no_source_id_keeps_a_null(self):
        pairs = espn_pairs([{'id': 1, 'sourceId': '401'},
                            {'id': 2, 'sourceId': None},
                            {'id': 3},
                            {'id': 4, 'sourceId': ''},
                            {'id': 5, 'sourceId': 'ESPN401'},
                            {'id': 6, 'sourceId': 402}])
        assert pairs == [(1, 401), (6, 402)], (
            'a game with no published event id must keep a NULL rather than '
            'a guess')

    def test_a_side_resolves_through_the_logo_id(self, database):
        assert teams_by_espn_id(database) == {
            2305: 'ncaambb:cbbd:team:342', 44: 'ncaambb:cbbd:team:8'}


class TestStoringPlays:
    def test_plays_are_stored_once_however_often_they_are_collected(
            self, database):
        reduced = espn_source.reduce_summary(summary(plays=4))
        key = 'ncaambb:cbbd:game:209753'
        assert upsert_plays(database, key, reduced) == 4
        assert upsert_plays(database, key, reduced) == 4
        held = database.execute(
            'SELECT COUNT(*) FROM game_play WHERE game_key = ?',
            (key,)).fetchone()[0]
        assert held == 4, 'a re-collection duplicated a game'

    def test_an_unresolved_side_keeps_its_espn_id_rather_than_vanishing(
            self, database):
        reduced = espn_source.reduce_summary(summary(plays=2, team='99999'))
        key = 'ncaambb:cbbd:game:209753'
        upsert_plays(database, key, reduced)
        rows = database.execute(
            'SELECT team_key, espn_team_id FROM game_play').fetchall()
        assert [row['team_key'] for row in rows] == [None, None]
        assert [row['espn_team_id'] for row in rows] == [99999, 99999], (
            'dropping an unresolved side deletes every play of a game '
            'against an opponent outside Division I')

    def test_the_play_kind_is_stored_by_name_as_well_as_id(self, database):
        reduced = espn_source.reduce_summary(summary(plays=1))
        upsert_plays(database, 'ncaambb:cbbd:game:209753', reduced)
        row = database.execute(
            'SELECT type_id, type_name FROM game_play').fetchone()
        assert (row['type_id'], row['type_name']) == (92, 'JumpShot')


class TestCollectingASeason:
    def test_a_failed_game_is_a_fault_and_the_run_says_so(self, database):
        def fetcher(event_id):
            raise espn_source.EspnError(f'Event {event_id} refused with HTTP 404')

        report = espn_plays.collect(database, 2027, fetcher=fetcher, pause=0,
                                    sleeper=lambda _: None)
        assert report['games_attempted'] == 1
        assert report['games_stored'] == 0
        assert len(report['faults']) == 1
        assert '404' in report['faults'][0]['reason']
        assert report['files'] == [], 'nothing should be written for a fault'

    def test_a_collected_game_is_written_and_counted(self, database, tmp_path):
        def fetcher(event_id):
            assert event_id == 401817527
            return summary(plays=5), 240_000

        report = espn_plays.collect(database, 2027, fetcher=fetcher, pause=0,
                                    root=tmp_path / 'plays')
        assert report['games_stored'] == 1
        assert report['counts']['plays'] == 5
        assert report['counts']['with_coordinate'] == 5
        assert report['raw_bytes_fetched'] == 240_000
        assert report['rows_stored'] == 5
        assert len(report['files']) == 1
        written = tmp_path / 'plays' / '2027' / '2025-11.json.gz'
        assert written.exists()
        payload = json.loads(gzip.open(written, 'rb').read())
        assert list(payload['games']) == ['ncaambb:cbbd:game:209753']
        assert payload['fields'] == list(espn_source.PLAY_FIELDS)
        assert report['files'][0]['bytes'] < report['raw_bytes_fetched'], (
            'the point of reducing is that what we keep is smaller than '
            'what we fetched')

    def test_a_game_already_held_is_not_fetched_again(self, database,
                                                      tmp_path):
        upsert_plays(database, 'ncaambb:cbbd:game:209753',
                     espn_source.reduce_summary(summary(plays=2)))
        asked = []

        def fetcher(event_id):
            asked.append(event_id)
            return summary(), 1000

        report = espn_plays.collect(database, 2027, fetcher=fetcher, pause=0,
                                    root=tmp_path / 'plays')
        assert asked == [], 'a resumed run refetched a game it already held'
        assert report['games_already_held'] == 1
        assert report['games_attempted'] == 0

    def test_refetch_asks_again(self, database, tmp_path):
        upsert_plays(database, 'ncaambb:cbbd:game:209753',
                     espn_source.reduce_summary(summary(plays=2)))
        asked = []

        def fetcher(event_id):
            asked.append(event_id)
            return summary(plays=6), 1000

        report = espn_plays.collect(database, 2027, fetcher=fetcher, pause=0,
                                    root=tmp_path / 'plays', refetch=True)
        assert asked == [401817527]
        assert report['counts']['plays'] == 6

    def test_a_month_already_on_disk_is_extended_not_replaced(
            self, database, tmp_path):
        root = tmp_path / 'plays'
        espn_plays.write_month(
            2027, '2025-11', {'ncaambb:cbbd:game:111': {'plays': []}}, root)

        def fetcher(event_id):
            return summary(plays=2), 1000

        report = espn_plays.collect(database, 2027, fetcher=fetcher, pause=0,
                                    root=root)
        payload = espn_plays.read_month(
            espn_plays.store_path(2027, '2025-11', root))
        assert sorted(payload['games']) == ['ncaambb:cbbd:game:111',
                                            'ncaambb:cbbd:game:209753'], (
            'a second run deleted the first run\'s games')
        assert report['files'][0]['games'] == 2

    def test_only_finished_games_are_collected(self, database, tmp_path):
        database.execute("UPDATE game SET status = 'scheduled'")
        database.commit()

        def fetcher(event_id):
            raise AssertionError('an unplayed game was asked for')

        report = espn_plays.collect(database, 2027, fetcher=fetcher, pause=0,
                                    root=tmp_path / 'plays')
        assert report['games_in_archive'] == 0
        assert report['games_attempted'] == 0


class TestLoadingWithoutAskingEspn:
    def test_stored_plays_load_back(self, database, tmp_path):
        root = tmp_path / 'plays'

        def fetcher(event_id):
            return summary(plays=3), 1000

        espn_plays.collect(database, 2027, fetcher=fetcher, pause=0, root=root)
        database.execute('DELETE FROM game_play')
        database.commit()
        loaded = espn_plays.load(database, 2027, root=root)
        assert loaded == {'season': 2027, 'files': 1, 'games': 1, 'rows': 3,
                          'games_not_in_archive': []}
        assert database.execute(
            'SELECT COUNT(*) FROM game_play').fetchone()[0] == 3

    def test_a_stored_game_the_archive_lost_is_reported_not_written(
            self, database, tmp_path):
        root = tmp_path / 'plays'
        reduced = espn_source.reduce_summary(summary(plays=2))
        espn_plays.write_month(2027, '2025-11',
                               {'ncaambb:cbbd:game:999999': reduced}, root)
        loaded = espn_plays.load(database, 2027, root=root)
        assert loaded['games'] == 0
        assert loaded['games_not_in_archive'] == ['ncaambb:cbbd:game:999999']


class TestTheRequestItself:
    def test_a_404_is_not_retried(self):
        calls = []

        def opener(request, timeout=None):
            calls.append(request.full_url)
            raise urllib.error.HTTPError(request.full_url, 404, 'Not Found',
                                          {}, None)

        with pytest.raises(espn_source.EspnError):
            espn_source.get_summary(401, opener=opener,
                                    sleeper=lambda _: None)
        assert len(calls) == 1, 'a 404 cannot be cured by asking again'

    def test_a_503_is_retried_and_can_succeed(self):
        calls = []

        class Response:
            def read(self, _size):
                return b'{"plays": []}'

            def __enter__(self):
                return self

            def __exit__(self, *_):
                return False

        def opener(request, timeout=None):
            calls.append(request.full_url)
            if len(calls) < 3:
                raise urllib.error.HTTPError(request.full_url, 503, 'nope',
                                              {}, None)
            return Response()

        payload, size = espn_source.get_summary(401, opener=opener,
                                                sleeper=lambda _: None)
        assert payload == {'plays': []}
        assert size == 13
        assert len(calls) == 3

    def test_the_event_id_is_what_is_asked_for(self):
        seen = {}

        class Response:
            def read(self, _size):
                return b'{}'

            def __enter__(self):
                return self

            def __exit__(self, *_):
                return False

        def opener(request, timeout=None):
            seen['url'] = request.full_url
            return Response()

        espn_source.get_summary(401817527, opener=opener)
        assert 'event=401817527' in seen['url']
        assert 'mens-college-basketball' in seen['url']


class TestTheEntryPointRuns:
    def test_main_loads_from_disk_without_touching_espn(self, database,
                                                        tmp_path, monkeypatch,
                                                        capsys):
        root = tmp_path / 'plays'
        reduced = espn_source.reduce_summary(summary(plays=2))
        espn_plays.write_month(2027, '2025-11',
                               {'ncaambb:cbbd:game:209753': reduced}, root)
        monkeypatch.setattr(espn_plays, 'connect', lambda path=None: database)

        def refuse(*_args, **_kwargs):
            raise AssertionError('--load-only asked ESPN for something')

        monkeypatch.setattr(espn_source, 'get_summary', refuse)
        code = espn_plays.main(['--season', '2027', '--load-only',
                                '--root', str(root)])
        assert code == 0
        assert 'Loaded 2 plays' in capsys.readouterr().out

    def test_main_exits_non_zero_when_a_game_could_not_be_collected(
            self, database, tmp_path, monkeypatch, capsys):
        monkeypatch.setattr(espn_plays, 'connect', lambda path=None: database)
        monkeypatch.setattr(
            espn_source, 'get_summary',
            lambda event_id: (_ for _ in ()).throw(
                espn_source.EspnError('refused with HTTP 500')))
        code = espn_plays.main(['--season', '2027', '--pause', '0',
                                '--root', str(tmp_path / 'plays'),
                                '--report', str(tmp_path / 'r.json')])
        assert code == 1, (
            'a season collected with faults must not exit as a success')
        assert 'could not be collected' in capsys.readouterr().out
        assert json.loads((tmp_path / 'r.json').read_text())['faults']


class TestTheSizing:
    def test_the_projection_uses_the_games_in_the_files(self):
        sizing = __import__('importlib').import_module
        import sys as _sys
        _sys.path.insert(0, 'scripts')
        import size_cbb_play_archive as sizer
        report = {'games_stored': 10,
                  'counts': {'plays': 3700},
                  'files': [{'month': '2025-11', 'games': 10,
                             'bytes': 100_000}]}
        measured = sizer.summarize(report, games_a_season=654)
        assert measured['bytes_a_game'] == 10_000
        assert measured['plays_a_game'] == 370
        assert measured['season_bytes'] == 6_540_000
        assert measured['archive_bytes'] == 6_540_000 * measured['seasons']
        assert 'DOES NOT FIT' not in sizer.render(measured)

    def test_an_archive_over_the_ceiling_says_so(self):
        import sys as _sys
        _sys.path.insert(0, 'scripts')
        import size_cbb_play_archive as sizer
        report = {'games_stored': 1, 'counts': {'plays': 400},
                  'files': [{'month': '2025-11', 'games': 1,
                             'bytes': 2_000_000}]}
        measured = sizer.summarize(report, games_a_season=654)
        assert measured['fits'] is False
        assert 'DOES NOT FIT' in sizer.render(measured)
