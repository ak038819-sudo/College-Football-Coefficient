"""The NBA source-freshness report.

Every assertion here is the 2026-12-04 incident in miniature: the pipeline was
green, the published export was stamped twenty minutes old, and its newest
final was a game played two days earlier because the SOURCE had stopped
publishing. The report exists to say that out loud, and these tests hold it to
saying it without ever being able to end a run.
"""

import json
from datetime import datetime, timezone
from urllib.error import HTTPError

import pytest

from src.nba import freshness, store as store_module

NOW = datetime(2026, 12, 4, 5, 0, tzinfo=timezone.utc)


class _Response:
    def __init__(self, body, status=200):
        self._body, self.status = body, status

    def read(self, _size=None):
        return self._body

    def __enter__(self):
        return self

    def __exit__(self, *_):
        return False


def _opener(stamp='2026-12-03 08:03:09 EST'):
    def open_url(_request, timeout=None):
        return _Response(json.dumps({'last_updated': stamp}).encode())
    return open_url


@pytest.fixture
def connection(tmp_path):
    return store_module.connect(tmp_path / 'nba.db')


def _store_game(connection, date, completed=1):
    connection.execute(
        'INSERT OR REPLACE INTO team (team_key, team_id, name)'
        ' VALUES (?, ?, ?)', ('nba:espn:team:1', 1, 'Atlanta Hawks'))
    connection.execute(
        'INSERT OR REPLACE INTO team (team_key, team_id, name)'
        ' VALUES (?, ?, ?)', ('nba:espn:team:2', 2, 'Boston Celtics'))
    connection.execute(
        'INSERT OR REPLACE INTO game (game_key, provider_id, season,'
        ' season_label, season_type, game_date, completed, home_team_key,'
        ' away_team_key, home_team_id, away_team_id)'
        ' VALUES (?, ?, 2027, "2026-27", "regular", ?, ?,'
        ' "nba:espn:team:1", "nba:espn:team:2", 1, 2)',
        (f'nba:espn:game:{date}', f'p{date}', date, completed))
    connection.commit()


def test_the_timestamp_file_is_asked_for_beside_the_season_files():
    url = freshness.timestamp_url('schedule')
    assert url.endswith('/espn_nba_schedules/timestamp.json')
    # The same release tag the data comes from, not a guessed sibling path.
    assert url.rsplit('/', 2)[-2] == 'espn_nba_schedules'


def test_an_unknown_dataset_is_refused():
    with pytest.raises(Exception, match='Unknown dataset'):
        freshness.timestamp_url('shots')


def test_the_eastern_wall_clock_the_source_writes_is_read_as_a_moment():
    # The real string, copied from the live file on 2026-12-04. %Z cannot
    # parse "EST" portably, which is why the offsets are written down.
    moment = freshness.parse_stamp('2026-12-02 08:03:09 EST')
    assert moment == datetime(2026, 12, 2, 13, 3, 9, tzinfo=timezone.utc)
    assert freshness.parse_stamp('2026-12-02 08:03:09 EDT') == datetime(
        2026, 12, 2, 12, 3, 9, tzinfo=timezone.utc)


def test_a_stamp_in_a_zone_we_do_not_know_is_not_guessed_at():
    # Reading it as UTC would move a late source three to eight hours nearer
    # the present and could call a stalled feed current.
    assert freshness.parse_stamp('2026-12-02 08:03:09 XYZ') is None
    assert freshness.parse_stamp('yesterday') is None
    assert freshness.parse_stamp('') is None


def test_a_source_that_published_last_night_is_current(connection):
    _store_game(connection, '2026-12-03')
    report = freshness.measure(connection, now=NOW, opener=_opener(),
                               sleep=lambda _s: None)
    assert report['stale'] == []
    assert report['newest_completed_game'] == '2026-12-03'
    assert 'publishing on time' in freshness.render(report)


def test_a_source_two_days_behind_is_named_in_the_report(connection):
    # The incident: a run on 2026-12-04 over a source whose last build was
    # 2026-12-02 13:03 UTC, forty hours earlier.
    _store_game(connection, '2026-12-01')
    report = freshness.measure(
        connection, now=NOW, opener=_opener('2026-12-02 08:03:09 EST'),
        sleep=lambda _s: None)
    assert set(report['stale']) == set(freshness.WATCHED)
    assert report['sources'][0]['age_hours'] == pytest.approx(39.9, abs=0.2)
    rendered = freshness.render(report)
    assert 'LATE' in rendered
    assert '2026-12-01' in rendered, 'the reader needs the game date too'


def test_the_two_ages_are_reported_separately(connection):
    # How late the source is and how old our newest game is are different
    # numbers, and a run that conflated them would read as fresh.
    _store_game(connection, '2026-12-01')
    report = freshness.measure(connection, now=NOW, opener=_opener(),
                               sleep=lambda _s: None)
    assert report['stale'] == []
    assert report['newest_completed_days'] == pytest.approx(3.2, abs=0.2)


def test_an_unplayed_game_is_not_mistaken_for_the_newest_result(connection):
    # The feed writes an unplayed NBA game 0-0 rather than NULL, so only
    # `completed` may answer this. Reading the newest game DATE instead would
    # report next April as the archive's newest result.
    _store_game(connection, '2026-12-01', completed=1)
    _store_game(connection, '2027-04-11', completed=0)
    assert freshness.newest_completed_game(connection) == '2026-12-01'


def test_an_unreadable_stamp_is_neither_fresh_nor_late(connection):
    report = freshness.measure(connection, now=NOW,
                               opener=_opener('whenever'),
                               sleep=lambda _s: None)
    assert report['stale'] == []
    assert set(report['unknown']) == set(freshness.WATCHED)
    assert 'unreadable stamp' in freshness.render(report)


def test_an_unestablished_freshness_is_never_reported_as_on_time(connection):
    """Codex on PR #263, P2: the all-current conclusion was reached by

    `not report['stale']`, so four unreadable stamps printed "The source is
    publishing on time" -- false reassurance in exactly the case this report
    exists to tell apart from verified freshness.
    """
    report = freshness.measure(connection, now=NOW,
                               opener=_opener('whenever'),
                               sleep=lambda _s: None)
    rendered = freshness.render(report)
    assert 'publishing on time' not in rendered
    assert 'could NOT be established' in rendered
    for name in freshness.WATCHED:
        assert f'`{name}`' in rendered
    # And mixed: one readable and current, the rest unreadable, is still not
    # a clean bill of health.
    stamps = iter(['2026-12-03 08:00:00 EST', 'whenever', 'whenever',
                   'whenever'])
    mixed = freshness.measure(
        connection, now=NOW,
        opener=lambda _r, timeout=None: _Response(
            json.dumps({'last_updated': next(stamps)}).encode()),
        sleep=lambda _s: None)
    assert 'publishing on time' not in freshness.render(mixed)


def test_a_source_known_current_everywhere_says_so(connection):
    # The other side of the line above: when every stamp was read and none is
    # late, the report must not hedge.
    rendered = freshness.render(freshness.measure(
        connection, now=NOW, opener=_opener(), sleep=lambda _s: None))
    assert 'publishing on time' in rendered
    assert 'could NOT be established' not in rendered


def test_a_fetch_failure_is_reported_rather_than_raised(connection):
    def refused(_request, timeout=None):
        raise HTTPError('u', 404, 'gone', {}, None)

    report = freshness.measure(connection, now=NOW, opener=refused,
                               sleep=lambda _s: None)
    assert report['stale'] == []
    assert all(row['error'] for row in report['sources'])
    assert 'not read' in freshness.render(report)


def test_the_timestamp_fetch_retries_the_expiring_redirect():
    # `timestamp.json` is reached over the same presigned redirect as the
    # data. Without the shared retry policy it would be the one fetch in the
    # module that gives up on the first 618.
    attempts = []

    def flaky(_request, timeout=None):
        attempts.append('try')
        if len(attempts) < 3:
            raise HTTPError('u', 618, 'jwt:expired', {}, None)
        return _Response(b'{"last_updated": "2026-12-03 08:00:00 EST"}')

    text, moment, error = freshness.fetch_stamp(
        'schedule', opener=flaky, sleep=lambda _s: None)
    assert error is None and moment is not None
    assert text == '2026-12-03 08:00:00 EST'
    assert len(attempts) == 3


def test_main_runs_the_report_and_cannot_fail_the_run(tmp_path, capsys,
                                                      monkeypatch):
    # THE MODULE'S OWN ENTRY POINT, which is what the workflow invokes. Twice
    # in this repository a src/nfl module reached main with a broken `main()`
    # because every test drove the functions under it.
    monkeypatch.setattr(freshness, 'fetch_stamp',
                        lambda dataset, **_k: ('2026-12-02 08:03:09 EST',
                                               freshness.parse_stamp(
                                                   '2026-12-02 08:03:09 EST'),
                                               None))
    code = freshness.main(['--db', str(tmp_path / 'nba.db')])
    out = capsys.readouterr().out
    assert code == 0, 'a stalled source must not fail the refresh'
    assert '### NBA source freshness' in out
    assert '::warning title=NBA source is late::schedule' in out


def test_main_can_be_asked_to_fail_when_stale(tmp_path, monkeypatch):
    # The option the workflow deliberately does not pass.
    monkeypatch.setattr(freshness, 'fetch_stamp',
                        lambda dataset, **_k: ('2026-12-02 08:03:09 EST',
                                               freshness.parse_stamp(
                                                   '2026-12-02 08:03:09 EST'),
                                               None))
    assert freshness.main(['--db', str(tmp_path / 'nba.db'),
                           '--fail-when-stale']) == 1
    assert freshness.main(['--db', str(tmp_path / 'nba.db'),
                           '--fail-when-stale',
                           '--stale-after-hours', '100000']) == 0
