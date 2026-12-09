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
from pathlib import Path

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


def add_game(connection, *, provider_id, event_id, playing_date='2025-11-03',
             status='final'):
    connection.execute(
        'INSERT INTO game (game_key, provider_id, season, season_label,'
        ' season_type, status, start_date, start_date_utc, playing_date,'
        ' home_team_key, away_team_key, espn_event_id, rateable,'
        ' division_one, exclusions) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,'
        ' ?, ?, ?, ?)',
        (f'ncaambb:cbbd:game:{provider_id}', provider_id, 2027, '2026-27',
         'regular', status, f'{playing_date}T01:00:00.000Z', playing_date,
         playing_date, 'ncaambb:cbbd:team:342', 'ncaambb:cbbd:team:8',
         event_id, 1, 1, '[]'))
    connection.commit()
    return f'ncaambb:cbbd:game:{provider_id}'


class TestTheContractFailsLoudly:
    @pytest.mark.parametrize('field', ['period', 'clock', 'type',
                                       'sequenceNumber'])
    def test_a_play_missing_a_field_it_reduces_is_refused(self, field):
        with pytest.raises(espn_source.PlayShapeError) as raised:
            espn_source.reduce_summary(summary(drop=field))
        assert field in str(raised.value)

    def test_a_final_game_with_no_plays_is_a_gap_not_an_empty_game(self):
        """It is not a game nobody played, and it is not a fault of ours
        either: ESPN publishes no plays for 0.4% of finished games and no
        retry recovers them."""
        with pytest.raises(espn_source.NoPlaysPublished) as raised:
            espn_source.reduce_summary(summary(plays=0), event_id=401817527)
        assert 'gap in the feed' in str(raised.value)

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

    def test_a_game_already_in_the_files_is_not_fetched_again(self, database,
                                                              tmp_path):
        root = tmp_path / 'plays'
        reduced = espn_source.reduce_summary(summary(plays=2))
        upsert_plays(database, 'ncaambb:cbbd:game:209753', reduced)
        espn_plays.write_month(2027, '2025-11',
                               {'ncaambb:cbbd:game:209753': reduced}, root)
        asked = []

        def fetcher(event_id):
            asked.append(event_id)
            return summary(), 1000

        report = espn_plays.collect(database, 2027, fetcher=fetcher, pause=0,
                                    root=root)
        assert asked == [], 'a resumed run refetched a game it already held'
        assert report['games_already_held'] == 1
        assert report['games_attempted'] == 0

    def test_a_game_held_only_in_the_database_is_collected_again(
            self, database, tmp_path):
        """The FILES are the archive, so the database cannot vouch for one.

        A run that commits a game and then dies before writing its file
        would otherwise mark it held and never store its plays on disk.
        """
        upsert_plays(database, 'ncaambb:cbbd:game:209753',
                     espn_source.reduce_summary(summary(plays=2)))
        asked = []

        def fetcher(event_id):
            asked.append(event_id)
            return summary(plays=3), 1000

        report = espn_plays.collect(database, 2027, fetcher=fetcher, pause=0,
                                    root=tmp_path / 'plays')
        assert asked == [401817527]
        assert report['games_stored'] == 1
        assert espn_plays.games_in_files(2027, tmp_path / 'plays') == {
            'ncaambb:cbbd:game:209753'}

    def test_an_interrupted_run_leaves_its_games_in_the_files(self, database,
                                                              tmp_path):
        root = tmp_path / 'plays'
        second = add_game(database, provider_id=209754, event_id=401817528)
        asked = []

        def fetcher(event_id):
            asked.append(event_id)
            if len(asked) > 1:
                raise KeyboardInterrupt('the runner was stopped')
            return summary(plays=4), 1000

        with pytest.raises(KeyboardInterrupt):
            espn_plays.collect(database, 2027, fetcher=fetcher, pause=0,
                               root=root, flush_every=1)
        held = espn_plays.games_in_files(2027, root)
        assert held == {'ncaambb:cbbd:game:209753'}, (
            'the first game was committed to the database but never reached '
            'the archive, so a later run would skip it forever')
        assert second not in held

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


    def test_a_summary_with_no_completion_metadata_is_still_not_stored(
            self, database, tmp_path):
        """Our archive called the game final, so an empty answer cannot pass
        as a game in progress and be skipped by every later run."""
        def fetcher(event_id):
            return {}, 20

        report = espn_plays.collect(database, 2027, fetcher=fetcher, pause=0,
                                    root=tmp_path / 'plays')
        assert report['games_stored'] == 0
        assert len(report['games_without_plays']) == 1
        assert 'no plays' in report['games_without_plays'][0]['reason']
        assert report['faults'] == []
        assert report['files'] == []

    def test_a_game_espn_has_not_finished_is_not_stored_half(self, database,
                                                             tmp_path):
        def fetcher(event_id):
            return summary(plays=12, completed=False, state='in'), 1000

        report = espn_plays.collect(database, 2027, fetcher=fetcher, pause=0,
                                    root=tmp_path / 'plays')
        assert report['games_stored'] == 0, (
            'a part-played game stored now would never be collected again')
        assert 'does not call it completed' in report['faults'][0]['reason']


class TestReplacingAGamesPlays:
    def test_a_play_the_feed_no_longer_sends_is_removed(self, database):
        key = 'ncaambb:cbbd:game:209753'
        upsert_plays(database, key, espn_source.reduce_summary(summary(plays=4)))
        upsert_plays(database, key, espn_source.reduce_summary(summary(plays=2)))
        rows = database.execute(
            'SELECT sequence FROM game_play WHERE game_key = ?'
            ' ORDER BY sequence', (key,)).fetchall()
        assert [row['sequence'] for row in rows] == [1, 2], (
            'a corrected play-by-play left the plays it no longer has behind, '
            'so the database and the file disagreed about the game')

    def test_another_games_plays_are_untouched(self, database):
        other = add_game(database, provider_id=209755, event_id=401817529)
        upsert_plays(database, other,
                     espn_source.reduce_summary(summary(plays=3)))
        upsert_plays(database, 'ncaambb:cbbd:game:209753',
                     espn_source.reduce_summary(summary(plays=1)))
        assert database.execute(
            'SELECT COUNT(*) FROM game_play WHERE game_key = ?',
            (other,)).fetchone()[0] == 3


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


def sizer():
    import sys as _sys
    _sys.path.insert(0, 'scripts')
    import size_cbb_play_archive as module
    return module


REPORT = {'games_stored': 10, 'keep': 'measured',
          'counts': {'plays': 5150, 'plays_in_feed': 15450,
                     'plays_dropped': 10300},
          'files': [{'month': '2025-11', 'games': 10, 'bytes': 53_240}]}


class TestTheSizing:
    def test_the_games_a_season_come_from_the_archive_not_a_constant(self):
        """A constant of 654 made a 390 MB archive read as 80 MB."""
        module = sizer()
        measured = module.summarize(REPORT, {2026: (6318, 6300),
                                             2027: (6072, 1831)})
        assert measured['bytes_a_game'] == 5324
        # 2026 is settled, so its finished games are counted; 2027 is still
        # being played, so its whole schedule is.
        assert measured['seasons'][2026]['games'] == 6300
        assert measured['seasons'][2027]['games'] == 6072
        assert measured['seasons'][2027]['used_schedule'] is True
        assert round(measured['held_bytes'] / 1e6) == 66

    def test_a_season_in_progress_is_projected_on_its_whole_schedule(self):
        module = sizer()
        measured = module.summarize(REPORT, {2027: (6072, 1831)})
        assert measured['seasons'][2027]['games'] == 6072, (
            '1,831 games collected so far says nothing about what the '
            'season costs in April')

    def test_an_archive_over_the_ceiling_says_so(self):
        module = sizer()
        counts = {season: (6000, 6000) for season in range(2015, 2028)}
        measured = module.summarize(REPORT, counts)
        text = module.render(measured)
        assert measured['held_bytes'] > 400_000_000
        assert measured['everything_fits'] is False
        assert 'does\n  NOT' in text or 'does \nNOT' in text or 'NOT' in text

    def test_reaching_back_to_2006_is_added_and_marked_an_estimate(self):
        module = sizer()
        measured = module.summarize(REPORT, {2015: (6000, 6000),
                                             2016: (6000, 6000)})
        assert measured['earliest_season_held'] == 2015
        assert measured['older_seasons_to_2006'] == 9
        assert measured['older_bytes'] == pytest.approx(
            9 * measured['held_bytes'] / 2)
        assert measured['everything_bytes'] == pytest.approx(
            measured['held_bytes'] + measured['older_bytes']), (
            'the seasons we do not hold yet have to be in the total, or the '
            'projection answers a question nobody asked')
        assert 'estimate' in module.render(measured)

    def test_the_whole_archive_fitting_is_said_plainly(self):
        module = sizer()
        measured = module.summarize(REPORT, {season: (10, 10) for season
                                             in range(2006, 2028)})
        assert measured['everything_fits'] is True
        assert 'The whole archive fits.' in module.render(measured)


def other_play(sequence, kind_id='155', kind='Defensive Rebound'):
    """A play that neither scored nor shot: what the narrowing drops."""
    body = play(sequence, scoring=False, shooting=False, coordinate=False)
    body['type'] = {'id': kind_id, 'text': kind}
    body.pop('scoreValue', None)
    body.pop('pointsAttempted', None)
    return body


class TestOnlyWhatAMeasureReads:
    """Austin's call, 2026-12-07: store shots, scores and the players
    involved, and drop the rest, because the whole archive does not fit."""

    def test_a_rebound_is_not_stored_and_is_tallied_by_name(self):
        payload = summary(plays=1)
        payload['plays'].append(other_play(2))
        reduced = espn_source.reduce_summary(payload)
        assert reduced['counts']['plays'] == 1, 'only the shot is stored'
        assert reduced['counts']['plays_in_feed'] == 2
        assert reduced['counts']['plays_dropped'] == 1
        assert reduced['counts']['dropped_by_type'] == {
            'Defensive Rebound': 1}, (
            'a saving reported only as a percentage does not say what the '
            'archive can no longer answer')

    def test_a_missed_shot_is_kept_even_though_it_scored_nothing(self):
        payload = summary(plays=1, scoring=False)
        reduced = espn_source.reduce_summary(payload)
        assert reduced['counts']['plays'] == 1
        assert reduced['counts']['plays_dropped'] == 0
        assert reduced['counts']['shooting'] == 1
        assert reduced['counts']['scoring'] == 0, (
            'a miss is the half of a shot chart that shows what was tried')

    def test_a_score_that_is_not_a_shot_is_kept(self):
        payload = summary(plays=1, shooting=False, scoring=True)
        reduced = espn_source.reduce_summary(payload)
        assert reduced['counts']['plays'] == 1, (
            'every change to the score has to survive or the score cannot '
            'be rebuilt from the rows'
        )

    def test_keeping_everything_is_still_possible(self):
        payload = summary(plays=1)
        payload['plays'].append(other_play(2))
        reduced = espn_source.reduce_summary(
            payload, keep=espn_source.KEEP_EVERYTHING)
        assert reduced['counts']['plays'] == 2
        assert reduced['counts']['plays_dropped'] == 0
        assert reduced['counts']['dropped_by_type'] == {}
        assert reduced['keep'] == 'everything'

    def test_a_keep_this_module_does_not_know_is_refused(self):
        with pytest.raises(ValueError):
            espn_source.reduce_summary(summary(plays=1), keep='some')

    def test_the_contract_still_runs_on_a_play_that_is_dropped(self):
        """The filter is applied AFTER the contract, never instead of it: a
        feed that changes the shape of its rebounds has still changed."""
        payload = summary(plays=1)
        broken = other_play(2)
        broken.pop('clock')
        payload['plays'].append(broken)
        with pytest.raises(espn_source.PlayShapeError):
            espn_source.reduce_summary(payload)

    def test_the_legend_names_only_the_kinds_that_are_stored(self):
        payload = summary(plays=1)
        payload['plays'].append(other_play(2))
        reduced = espn_source.reduce_summary(payload)
        assert reduced['type_names'] == {92: 'JumpShot'}, (
            'a reader of the file should not be given a legend for rows '
            'that are not in it')

    def test_the_placeholder_count_is_about_the_stored_plays(self):
        payload = summary(plays=1)
        dropped = other_play(2)
        dropped['coordinate'] = {'x': -214748365, 'y': -214748365}
        payload['plays'].append(dropped)
        counts = espn_source.reduce_summary(payload)['counts']
        assert counts['placeholder_coordinate'] == 0, (
            'a count beside with_coordinate has to be measured over the '
            'same rows')

    def test_the_file_says_it_holds_a_narrowed_archive(self, database,
                                                       tmp_path):
        def fetcher(event_id):
            payload = summary(plays=2)
            payload['plays'].append(other_play(3))
            return payload, 240_000

        report = espn_plays.collect(database, 2027, fetcher=fetcher, pause=0,
                                    root=tmp_path / 'plays')
        assert report['keep'] == 'measured'
        assert report['counts']['plays'] == 2
        assert report['dropped_by_type'] == {'Defensive Rebound': 1}
        written = tmp_path / 'plays' / '2027' / '2025-11.json.gz'
        payload = json.loads(gzip.open(written, 'rb').read())
        assert payload['keep'] == 'measured', (
            'a narrowed archive that does not say so reads, years later, as '
            'a season where nobody fouled')
        stored = payload['games']['ncaambb:cbbd:game:209753']['plays']
        assert len(stored) == 2

    def test_the_report_says_what_was_dropped_and_what_it_costs(self,
                                                               database,
                                                               tmp_path):
        def fetcher(event_id):
            payload = summary(plays=1)
            payload['plays'] += [other_play(2),
                                 other_play(3, '598', 'Turnover')]
            return payload, 240_000

        report = espn_plays.collect(database, 2027, fetcher=fetcher, pause=0,
                                    root=tmp_path / 'plays')
        text = espn_plays.render(report)
        assert '1 plays stored' in text
        assert 'The feed carried 3 plays and 2 were dropped (66.7%)' in text
        assert 'only a play that scored or was a shot is stored' in text, (
            'the report has to say what the rule is, not only how much it '
            'saved')
        assert '| Defensive Rebound | 1 |' in text
        assert '| Turnover | 1 |' in text
        assert 'box scores' in text, (
            'what the drop does not cost belongs beside what it does')

    def test_keeping_everything_says_nothing_about_dropping(self, database,
                                                            tmp_path):
        def fetcher(event_id):
            return summary(plays=2), 240_000

        report = espn_plays.collect(database, 2027, fetcher=fetcher, pause=0,
                                    root=tmp_path / 'plays',
                                    keep=espn_source.KEEP_EVERYTHING)
        assert 'were dropped' not in espn_plays.render(report)

    def test_the_projection_says_which_rule_it_measured(self):
        module = sizer()
        text = module.render(module.summarize(REPORT, {2027: (6000, 6000)}))
        assert 'only the plays a measure reads' in text
        assert '67% of what the feed carried' in text, (
            'a cost a game means nothing without the rule it was measured '
            'under')


class TestTheWorkflow:
    """The collector only ever runs in CI, because this container's proxy
    refuses every espn.com host, so the workflow is part of the layer."""

    @staticmethod
    def workflow():
        import yaml
        return yaml.safe_load(
            Path('.github/workflows/cbb-plays.yml').read_text())

    def test_the_run_asks_cbbd_for_nothing(self):
        steps = self.workflow()['jobs']['collect']['steps']
        build = [step for step in steps if '--schedule-only'
                 in (step.get('run') or '')]
        assert build, (
            'without --schedule-only the ingest step fetches rosters, and '
            'this run is supposed to read the committed cache only')

    def test_the_keep_rule_is_passed_and_defaults_to_measured(self):
        job = self.workflow()['jobs']['collect']
        assert job['env']['KEEP'] == "${{ inputs.keep || 'measured' }}"
        collect = [step.get('run') or '' for step in job['steps']
                   if 'espn_plays' in (step.get('run') or '')]
        assert collect and '--keep "$KEEP"' in collect[0], (
            'a run that cannot say which rule it stored under cannot be '
            'compared with another one')

    def test_it_commits_nothing_and_cannot(self):
        workflow = self.workflow()
        assert workflow['permissions'] == {'contents': 'read'}
        runs = ' '.join(step.get('run') or '' for step
                        in workflow['jobs']['collect']['steps'])
        assert 'git push' not in runs and 'git commit' not in runs, (
            "nothing of ESPN's enters the repository until the "
            'redistribution question is settled')


class TestAGapInTheFeedIsNotAFailureOfOurs:
    """Measured over the whole 2025-26 season (run 48335525693): ESPN calls
    25 of 6,300 games final and publishes no plays for them, 0.4%. Counting
    each as a fault made a season collection exit red over four tenths of a
    percent, which teaches a reader that red means nothing."""

    @staticmethod
    def feed(missing):
        def fetcher(event_id):
            if event_id in missing:
                return summary(plays=0), 20
            return summary(plays=2), 240_000
        return fetcher

    def test_a_handful_of_missing_games_does_not_fail_the_run(
            self, database, tmp_path):
        for index in range(40):
            add_game(database, provider_id=900 + index,
                     event_id=500000 + index)
        report = espn_plays.collect(
            database, 2027, fetcher=self.feed({500003}), pause=0,
            root=tmp_path / 'plays')
        assert len(report['games_without_plays']) == 1
        assert report['faults'] == []
        assert report['gaps_tolerated'] is True
        assert report['games_stored'] == report['games_attempted'] - 1

    def test_a_feed_that_has_stopped_publishing_plays_does_fail_it(
            self, database, tmp_path):
        events = set()
        for index in range(40):
            add_game(database, provider_id=900 + index,
                     event_id=500000 + index)
            events.add(500000 + index)
        report = espn_plays.collect(
            database, 2027, fetcher=self.feed(events), pause=0,
            root=tmp_path / 'plays')
        assert report['gaps_tolerated'] is False, (
            'a few games missing is the feed; every game missing is a '
            'change at their end and must not pass quietly')

    def test_every_missing_game_is_named(self, database, tmp_path):
        for index in range(40):
            add_game(database, provider_id=900 + index,
                     event_id=500000 + index)
        report = espn_plays.collect(
            database, 2027, fetcher=self.feed({500007}), pause=0,
            root=tmp_path / 'plays')
        text = espn_plays.render(report)
        assert 'GAP IN THE FEED' in text
        assert 'ncaambb:cbbd:game:907' in text, (
            'an archive that skips a game without naming it is the thing '
            'this layer exists not to be')
        assert 'the run is not failed for it' in text

    def test_collecting_the_same_season_twice_stays_green(
            self, database, tmp_path):
        """A gap game never gets a file or a database row, so it is pending
        again on every later run while the games around it are skipped. With
        the share measured against the WORKLIST, a season collected once at a
        tolerated 2.4% comes back as 100% gaps and the run goes red -- the
        very false alarm this rule exists to remove. Codex, PR #279."""
        for index in range(40):
            add_game(database, provider_id=900 + index,
                     event_id=500000 + index)
        root = tmp_path / 'plays'
        first = espn_plays.collect(
            database, 2027, fetcher=self.feed({500003}), pause=0, root=root)
        assert first['gaps_tolerated'] is True
        assert round(first['gap_share'], 4) == round(1 / 41, 4)
        second = espn_plays.collect(
            database, 2027, fetcher=self.feed({500003}), pause=0, root=root)
        assert second['games_attempted'] == 1, (
            'the 39 stored games are skipped, so the only game retried is '
            'the one the feed has nothing for'
        )
        assert second['gap_share'] == first['gap_share'], (
            'the same archive with the same hole in it is the same share, '
            'whatever a run happened to have left to do'
        )
        assert second['gaps_tolerated'] is True, (
            're-running a collected season must not go red'
        )

    def test_the_share_is_measured_against_the_archive(self, database,
                                                       tmp_path):
        for index in range(40):
            add_game(database, provider_id=900 + index,
                     event_id=500000 + index)
        root = tmp_path / 'plays'
        espn_plays.collect(database, 2027, fetcher=self.feed({500003}),
                           pause=0, root=root)
        report = espn_plays.collect(
            database, 2027, fetcher=self.feed({500003}), pause=0, root=root)
        # 41, not 40: the database fixture already carries a game of its
        # own, which is Codex's own arithmetic on this finding.
        assert report['games_accounted'] == 41
        assert report['games_attempted'] == 1
        assert espn_plays.render(report).count('of the 41 games') == 1

    @staticmethod
    def report(gaps, tolerated):
        return {
            'season': 2027, 'games_in_archive': 40, 'games_already_held': 0,
            'games_attempted': 40, 'games_stored': 40 - gaps, 'faults': [],
            'games_without_plays': [{'game_key': f'g{index}',
                                     'event_id': index,
                                     'reason': 'no plays'}
                                    for index in range(gaps)],
            'gap_share': gaps / 40, 'gaps_tolerated': tolerated,
            'games_accounted': 40,
            'rows_stored': 0, 'counts': {'plays': 0, 'with_athlete': 0,
                                         'with_coordinate': 0,
                                         'placeholder_coordinate': 0,
                                         'scoring': 0, 'shooting': 0,
                                         'shots_with_coordinate': 0,
                                         'plays_in_feed': 0,
                                         'plays_dropped': 0},
            'dropped_by_type': {}, 'raw_bytes_fetched': 0, 'files': [],
            'unknown_play_keys': [], 'keep': 'measured',
        }

    def test_a_tolerated_gap_leaves_the_run_green(self, monkeypatch,
                                                  tmp_path, database,
                                                  capsys):
        monkeypatch.setattr(espn_plays, 'collect',
                            lambda *a, **k: self.report(1, True))
        code = espn_plays.main(['--season', '2027',
                                '--db', str(tmp_path / 'cbb.db')])
        assert code == 0
        assert '::warning::' in capsys.readouterr().out, (
            'green, but it has to say what is missing')

    def test_a_feed_wide_gap_fails_the_run(self, monkeypatch, tmp_path,
                                           database, capsys):
        monkeypatch.setattr(espn_plays, 'collect',
                            lambda *a, **k: self.report(40, False))
        code = espn_plays.main(['--season', '2027',
                                '--db', str(tmp_path / 'cbb.db')])
        assert code == 1
        assert '::error::' in capsys.readouterr().out
