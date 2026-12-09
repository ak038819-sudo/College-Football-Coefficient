"""The probe has to tell three states apart and keep nothing it reads.

A season ESPN has no play-by-play for, a season it answered with
play-by-play, and a season whose request FAILED are three different
findings, and collapsing any two of them would send someone backfilling
years that were never there or abandoning years that are. The other thing
these tests hold the probe to is that it banks no ESPN content: every
field in its report is a count, a key name, an id, a status or a
duration, which is what makes running it a measurement rather than a
collection.
"""
from __future__ import annotations

import json
import sys
import urllib.error
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'scripts'))

import probe_espn_feeds as probe  # noqa: E402
import report_espn_feed_probe as render  # noqa: E402

PLAYER_NAME = 'Zephyr Quicksilver'
PLAY_TEXT = 'Zephyr Quicksilver pass complete to the 34 for a touchdown'


def football_summary(*, plays=4, participants=True, drives=2,
                     win_probability=3, player_rows=2):
    return {
        'header': {
            'id': '401628319',
            'season': {'year': 2024, 'type': 2},
            'week': 5,
            'competitions': [{
                'date': '2024-09-28T16:00Z',
                'neutralSite': False,
                'status': {'type': {'state': 'post'}},
                'competitors': [
                    {'id': '2306', 'score': '31',
                     'team': {'abbreviation': 'KU'}},
                    {'id': '2305', 'score': '17',
                     'team': {'abbreviation': 'KSU'}},
                ],
            }],
        },
        'plays': [
            {'id': str(index),
             'text': PLAY_TEXT,
             'clock': {'displayValue': '12:04'},
             'coordinate': {'x': 34, 'y': 12},
             'homeWinPercentage': 0.61,
             'participants': ([{'athlete': {'id': '4426339'}}]
                              if participants else [])}
            for index in range(plays)
        ],
        'drives': {'previous': [{'id': str(index), 'plays': []}
                                for index in range(drives)]},
        'scoringPlays': [{'id': '7'}],
        'boxscore': {
            'players': [{'statistics': [{'athletes': [
                {'athlete': {'id': '4426339', 'displayName': PLAYER_NAME},
                 'stats': ['10', '120']}
                for _ in range(player_rows)]}]}],
            'teams': [{'statistics': [{'name': 'totalYards',
                                       'displayValue': '402'}]}],
        },
        'winprobability': [{'homeWinPercentage': 0.5}
                           for _ in range(win_probability)],
        'pickcenter': [{'provider': {'name': 'ESPN BET'}}],
        'gameInfo': {'venue': {'id': '3698'}, 'attendance': 47233,
                     'officials': [{'displayName': 'A. Referee'}]},
        'leaders': [{'team': {'id': '2306'}}],
    }


def football_summary_with_plays_under_drives(*, drives=2, plays_each=6):
    """The real football shape: no top-level `plays`, one list per drive.

    The first real run of this probe reported that ESPN carries no
    play-by-play for college football or the NFL, over eighteen seasons,
    because it counted only the top-level array. It was the probe that
    was wrong, so the shape has a test.
    """
    payload = football_summary()
    payload.pop('plays')
    payload['drives'] = {'previous': [
        {'id': str(drive), 'plays': [
            {'id': f'{drive}-{index}',
             'text': PLAY_TEXT,
             'clock': {'displayValue': '12:04'},
             'start': {'down': 2, 'yardLine': 43},
             'participants': [{'athlete': {'id': '4426339'}}]}
            for index in range(plays_each)]}
        for drive in range(drives)]}
    return payload


def bare_summary():
    """A season ESPN files the result of and nothing else."""
    return {
        'header': {
            'id': '222340258',
            'season': {'year': 2002, 'type': 2},
            'competitions': [{
                'date': '2002-08-22T23:00Z',
                'status': {'type': {'state': 'post'}},
                'competitors': [
                    {'id': '2306', 'score': '13',
                     'team': {'abbreviation': 'KU'}},
                    {'id': '2305', 'score': '10',
                     'team': {'abbreviation': 'KSU'}},
                ],
            }],
        },
        'boxscore': {'players': [], 'teams': []},
    }


class FakeRequester:
    """Answers each URL from a script, and records what was asked.

    `status` is carried through exactly as the real requester does, so a
    test can hand the probe a 404, a 429 or a timeout and see which of
    the three states it reports.
    """

    def __init__(self, answers):
        self.answers = answers
        self.asked = []
        self.log = []
        self.bytes_seen = 0

    def get(self, url, params=None, allow_browser_headers=True,
            describe='', pause=True):
        key = None
        if params and 'event' in params:
            key = ('summary', str(params['event']))
        elif params and 'dates' in params:
            key = ('scoreboard', str(params['dates']))
        elif '/seasons/' in url:
            key = ('events', url.split('/seasons/')[1].split('/')[0])
        self.asked.append(key)
        answer = self.answers.get(key, 404)
        if isinstance(answer, int):
            fetched = probe.Fetched(url, answer, 0.01,
                                    error=f'HTTP {answer}')
        else:
            fetched = probe.Fetched(url, 200, 0.01, body=answer)
            fetched.size = len(json.dumps(answer))
        self.log.append(fetched.record())
        return fetched

    def stats(self):
        return {'requests': len(self.log), 'bytes': 0, 'statuses': {'200': 1},
                'seconds_median': 0.01, 'seconds_max': 0.01,
                'rate_limited': 0}


def events_page(ids):
    return {'count': len(ids), 'pageCount': 1,
            'items': [{'$ref': 'https://sports.core.api.espn.com/v2/sports/'
                               f'football/leagues/college-football/events/{i}'}
                      for i in ids]}


class TestItTellsTheThreeStatesApart:
    def test_a_season_with_play_by_play_is_reported_as_such(self):
        requester = FakeRequester({
            ('events', '2024'): events_page(['1', '2', '3']),
            ('summary', '1'): football_summary(),
            ('summary', '2'): football_summary(),
            ('summary', '3'): football_summary(),
        })
        report = probe.probe_league(requester, ROOT, 'cfb', [2024], 3, [],
                                    0, probe.random.Random(1))
        table = probe.coverage_table(report)
        assert table[0]['answered'] == 3
        assert table[0]['plays'] == 3
        assert probe.first_season_with(table, 'plays') == 2024

    def test_a_season_whose_games_carry_no_plays_is_not_a_failure(self):
        requester = FakeRequester({
            ('events', '2002'): events_page(['9']),
            ('summary', '9'): bare_summary(),
        })
        report = probe.probe_league(requester, ROOT, 'cfb', [2002], 1, [],
                                    0, probe.random.Random(1))
        table = probe.coverage_table(report)
        assert table[0]['answered'] == 1, 'the game WAS answered'
        assert table[0]['plays'] == 0, 'and it carried no play-by-play'
        assert report['summary_failures'] == 0
        assert probe.first_season_with(table, 'plays') is None

    def test_a_season_that_could_not_be_asked_is_neither(self):
        requester = FakeRequester({('events', '1980'): 404})
        report = probe.probe_league(requester, ROOT, 'cfb', [1980], 2, [],
                                    0, probe.random.Random(1))
        season = report['seasons']['1980']
        assert season['enumeration']['ok'] is False
        assert season['enumeration']['status'] == 404
        assert season['sampled_event_ids'] == []
        table = probe.coverage_table(report)
        assert table[0]['enumerated'] is False
        assert table[0]['events'] is None, (
            'a season that was never answered must not report a count')

    def test_a_summary_that_failed_is_counted_as_a_failure(self):
        requester = FakeRequester({
            ('events', '2024'): events_page(['1', '2']),
            ('summary', '1'): football_summary(),
            ('summary', '2'): 429,
        })
        report = probe.probe_league(requester, ROOT, 'cfb', [2024], 2, [],
                                    0, probe.random.Random(1))
        assert report['summary_failures'] == 1
        assert report['seasons']['2024']['summaries'][1]['status'] == 429


class TestWhatASummaryIsSaidToHold:
    def test_every_section_is_counted(self):
        shape = probe.describe_summary(
            football_summary(plays=5, drives=3, win_probability=7,
                             player_rows=4), 1234)
        counts = shape['counts']
        assert counts['plays'] == 5
        assert counts['plays_with_participants'] == 5
        assert counts['plays_with_clock'] == 5
        assert counts['plays_with_coordinates'] == 5
        assert counts['drives'] == 3
        assert counts['win_probability'] == 7
        assert counts['box_player_rows'] == 4
        assert counts['box_player_rows_with_athlete_id'] == 4
        assert counts['box_team_stat_rows'] == 1
        assert counts['odds'] == 1
        assert counts['officials'] == 1
        assert shape['bytes'] == 1234
        assert shape['state'] == 'post'

    def test_a_play_by_play_that_names_nobody_is_told_apart(self):
        """The whole value of a proprietary feed is per-person work."""
        shape = probe.describe_summary(
            football_summary(plays=6, participants=False), 10)
        assert shape['counts']['plays'] == 6
        assert shape['counts']['plays_with_participants'] == 0

    def test_a_missing_section_counts_zero_rather_than_failing(self):
        shape = probe.describe_summary(bare_summary(), 10)
        assert shape['counts'] == {
            'plays': 0, 'plays_top_level': 0, 'plays_under_drives': 0,
            'plays_with_participants': 0, 'plays_with_clock': 0,
            'plays_with_coordinates': 0, 'plays_with_win_probability': 0,
            'plays_with_field_state': 0,
            'drives': 0, 'scoring_plays': 0, 'box_player_rows': 0,
            'box_player_rows_with_athlete_id': 0, 'box_team_stat_rows': 0,
            'win_probability': 0, 'odds': 0, 'officials': 0, 'leaders': 0}
        assert shape['venue'] is False
        assert shape['attendance'] is None

    def test_footballs_plays_hang_off_its_drives(self):
        shape = probe.describe_summary(
            football_summary_with_plays_under_drives(drives=4, plays_each=5),
            10)
        counts = shape['counts']
        assert counts['plays_top_level'] == 0
        assert counts['plays_under_drives'] == 20
        assert counts['plays'] == 20, (
            'football play-by-play is not a top-level array, and counting '
            'only that reported eighteen seasons of football as having no '
            'play-by-play at all')
        assert counts['drives'] == 4
        assert counts['plays_with_participants'] == 20
        assert counts['plays_with_field_state'] == 20

    def test_the_field_names_a_play_carries_are_recorded_not_its_values(self):
        shape = probe.describe_summary(
            football_summary_with_plays_under_drives(), 10)
        assert 'text' in shape['play_keys']
        assert 'start' in shape['play_keys']
        assert shape['participant_keys'] == ['athlete']
        assert PLAY_TEXT not in json.dumps(shape), (
            'the key names are the measurement; the text is ESPN\'s')

    def test_a_basketball_summary_has_no_drives_and_that_is_not_an_error(self):
        payload = football_summary()
        payload.pop('drives')
        shape = probe.describe_summary(payload, 10)
        assert shape['counts']['drives'] == 0
        assert shape['counts']['plays'] == 4


class TestItBanksNothingItReads:
    def test_no_espn_content_reaches_the_report(self):
        requester = FakeRequester({
            ('events', '2024'): events_page(['1']),
            ('summary', '1'): football_summary(),
        })
        report = probe.probe_league(requester, ROOT, 'cfb', [2024], 1, [],
                                    0, probe.random.Random(1))
        text = json.dumps(report)
        assert PLAYER_NAME not in text, 'a player name was kept'
        assert PLAY_TEXT not in text, 'a play description was kept'
        assert 'A. Referee' not in text, "an official's name was kept"
        assert 'totalYards' not in text, 'a statistic was kept'
        # Ids, dates and section names are the measurement itself.
        assert '401628319' in text


class TestItDoesNotOnlyLookAtOpeningWeek:
    def test_the_sample_is_spread_across_the_season(self):
        ids = [str(value) for value in range(100)]
        picked = probe.sample_events({'event_ids': ids}, 4,
                                     probe.random.Random(1))
        assert len(picked) == 4
        assert picked[0] == '0'
        assert picked[-1] != '3', 'the first four games is not a sample'
        assert int(picked[-1]) >= 70

    def test_a_short_season_is_taken_whole(self):
        picked = probe.sample_events({'event_ids': ['a', 'b']}, 5,
                                     probe.random.Random(1))
        assert picked == ['a', 'b']


class TestWhenASeasonIsCalledComplete:
    def test_one_game_carrying_a_section_is_not_the_season_carrying_it(self):
        table = [{'season': '2006', 'sampled': 3, 'answered': 3, 'plays': 1},
                 {'season': '2010', 'sampled': 3, 'answered': 3, 'plays': 3}]
        assert probe.first_season_with(table, 'plays') == 2010

    def test_a_season_nothing_answered_in_is_never_the_floor(self):
        table = [{'season': '1980', 'sampled': 3, 'answered': 0, 'plays': 0},
                 {'season': '2010', 'sampled': 2, 'answered': 2, 'plays': 2}]
        assert probe.first_season_with(table, 'plays') == 2010

    def test_a_season_whose_requests_partly_failed_is_not_the_floor(self):
        """One game out of three is not evidence about a season."""
        table = [{'season': '2001', 'sampled': 3, 'answered': 1, 'plays': 1},
                 {'season': '2005', 'sampled': 3, 'answered': 3, 'plays': 3}]
        assert probe.first_season_with(table, 'plays') == 2005


class TestTheRateCeiling:
    def test_the_burst_does_not_retry_away_the_refusal_it_looks_for(
            self, monkeypatch):
        """A 429 a retry rides out would report no rate limiting at all."""
        attempts = []

        def fake_urlopen(request, timeout=None):
            attempts.append(request.full_url)
            raise urllib.error.HTTPError(request.full_url, 429, 'Too Many',
                                          {}, None)

        monkeypatch.setattr(probe.urllib.request, 'urlopen', fake_urlopen)
        monkeypatch.setattr(probe, 'BACKOFF_SECONDS', 0)
        result = probe.burst_test(probe.Requester(pause=0, verbose=False),
                                  'nba', ['1', '2'], 5)
        assert result['requests'] == 1, 'it asked past the refusal'
        assert result['first_refusal_at'] == 1
        assert len(attempts) == 1, (
            f'the burst made {len(attempts)} HTTP attempts for one '
            'request, so a refusal could be retried away and reported '
            'as no rate limiting')

    def test_the_ordinary_requester_still_retries(self, monkeypatch):
        answers = [503, 503]

        class Response:
            status = 200
            headers = {}

            def read(self, _size):
                return b'{}'

            def __enter__(self):
                return self

            def __exit__(self, *_):
                return False

        def fake_urlopen(request, timeout=None):
            if answers:
                raise urllib.error.HTTPError(request.full_url, answers.pop(0),
                                              'Unavailable', {}, None)
            return Response()

        monkeypatch.setattr(probe.urllib.request, 'urlopen', fake_urlopen)
        monkeypatch.setattr(probe, 'BACKOFF_SECONDS', 0)
        requester = probe.Requester(pause=0, verbose=False)
        assert requester.get('https://example.invalid/x').ok
        assert requester.stats()['requests'] == 3

    def test_a_retried_refusal_is_still_in_the_log(self, monkeypatch):
        """The probe's whole headline is "no rate limiting was observed"."""
        answers = [429, 200]

        class Response:
            status = 200
            headers = {}

            def read(self, _size):
                return b'{"ok": true}'

            def __enter__(self):
                return self

            def __exit__(self, *_):
                return False

        def fake_urlopen(request, timeout=None):
            status = answers.pop(0)
            if status == 200:
                return Response()
            raise urllib.error.HTTPError(request.full_url, status,
                                          'Too Many Requests', {}, None)

        monkeypatch.setattr(probe.urllib.request, 'urlopen', fake_urlopen)
        monkeypatch.setattr(probe, 'BACKOFF_SECONDS', 0)
        requester = probe.Requester(pause=0, verbose=False)
        fetched = requester.get('https://example.invalid/summary')
        assert fetched.ok, 'the retry did succeed'
        stats = requester.stats()
        assert stats['requests'] == 2, (
            'a retried refusal was logged as one request')
        assert stats['rate_limited'] == 1, (
            'a 429 ridden out by a retry would be reported as no rate '
            'limiting at all, which is the one thing this probe exists '
            'to measure')
        assert stats['statuses'] == {'200': 1, '429': 1}

    def test_the_burst_stops_at_the_first_refusal(self, monkeypatch):
        statuses = [200, 200, 429, 200, 200]
        calls = []

        class Burst:
            def __init__(self, *args, **kwargs):
                self.log = []
                self.bytes_seen = 0

            def get(self, url, params=None, **kwargs):
                calls.append(params['event'])
                status = statuses[len(calls) - 1]
                return probe.Fetched(url, status, 0.01,
                                     body={} if status == 200 else None,
                                     error=None if status == 200 else 'HTTP 429')

        monkeypatch.setattr(probe, 'Requester', Burst)
        result = probe.burst_test(FakeRequester({}), 'nba', ['1', '2'], 5)
        assert result['requests'] == 3, 'it kept asking after a 429'
        assert result['first_refusal_at'] == 3
        assert result['statuses']['429'] == 1

    def test_no_event_ids_means_no_burst(self):
        result = probe.burst_test(FakeRequester({}), 'nba', [], 25)
        assert result['ran'] is False


class TestEnumeratingASeasonThatDoesNotFitOnOnePage:
    def test_every_page_is_followed(self):
        """An NBA season is 1,239 events against a 1,000-event page."""
        requester = FakeRequester({})
        pages = {1: events_page([str(i) for i in range(1000)]),
                 2: events_page([str(i) for i in range(1000, 1239)])}
        for page in pages.values():
            page['count'] = 1239
            page['pageCount'] = 2
        asked = []

        def get(url, params=None, **kwargs):
            page = (params or {}).get('page', 1)
            asked.append(page)
            fetched = probe.Fetched(url, 200, 0.01, body=pages[page])
            fetched.size = 10
            requester.log.append(fetched.record())
            return fetched

        requester.get = get
        enumerated = probe.enumerate_season(requester, 'nba', 2024)
        assert asked == [1, 2]
        assert enumerated['ok'] is True
        assert enumerated['returned'] == 1239
        assert enumerated['event_ids'][-1] == '1238', (
            'the last event of the season was never in the sample'
        )

    def test_a_page_that_failed_means_the_season_is_not_enumerated(self):
        requester = FakeRequester({})
        first = events_page([str(i) for i in range(1000)])
        first['count'], first['pageCount'] = 1239, 2

        def get(url, params=None, **kwargs):
            if (params or {}).get('page', 1) == 1:
                fetched = probe.Fetched(url, 200, 0.01, body=first)
                fetched.size = 10
            else:
                fetched = probe.Fetched(url, 500, 0.01, error='HTTP 500')
            requester.log.append(fetched.record())
            return fetched

        requester.get = get
        enumerated = probe.enumerate_season(requester, 'nba', 2024)
        assert enumerated['ok'] is False
        assert enumerated['count'] is None, (
            'a half-enumerated season must not report a game count')
        assert enumerated['event_ids'] == []
        assert 'page 2 of 2' in enumerated['error']


class TestTheJoinToOurArchive:
    def test_our_football_game_ids_are_espn_event_ids(self):
        """Measured, not assumed: `ui/data/games/` is keyed on them."""
        games = probe.our_cfb_games(ROOT, 2024)
        assert games, 'the 2024 export was not read'
        event_id = next(iter(games))
        summary = {'ok': True, 'season': 2024,
                   'requested_event_id': event_id,
                   'competitor_ids': [], 'competitor_abbreviations': [],
                   'date': games[event_id]['date'], 'counts': {}}
        join = probe.measure_join(ROOT, 'cfb', [summary], [])
        assert join['games_matched_on_id'] == 1

    def test_an_unknown_football_game_matches_on_date_and_sides(self):
        games = probe.our_cfb_games(ROOT, 2024)
        teams = probe.cfb_espn_team_ids(ROOT)
        ours = {team: espn for espn, team in teams.items()}
        pick = next(game for game in games.values()
                    if game['home_id'] in ours and game['away_id'] in ours)
        summary = {'ok': True, 'season': 2024,
                   'requested_event_id': '999999999',
                   'competitor_ids': [ours[pick['home_id']],
                                      ours[pick['away_id']]],
                   'competitor_abbreviations': [],
                   'date': pick['date'] + 'T16:00Z', 'counts': {}}
        join = probe.measure_join(ROOT, 'cfb', [summary], [])
        assert join['games_matched_on_id'] == 0
        assert join['games_matched_on_date_and_sides'] == 1

    def test_the_nba_archive_is_keyed_on_the_event_id(self):
        ids = probe.our_nba_event_ids(ROOT, 2024)
        assert ids and len(ids) > 1000, 'the 2024 NBA games were not read'
        summary = {'ok': True, 'season': 2024,
                   'requested_event_id': next(iter(ids)),
                   'competitor_ids': ['1'],
                   'competitor_abbreviations': ['ATL'], 'counts': {}}
        join = probe.measure_join(ROOT, 'nba', [summary], [])
        assert join['games_matched'] == 1
        assert join['team_sides_matched'] == 1

    def test_the_nfl_has_no_espn_id_so_the_join_is_an_abbreviation(self):
        summary = {'ok': True, 'competitor_ids': ['22', '1'],
                   'competitor_abbreviations': ['WSH', 'ARI'], 'counts': {}}
        join = probe.measure_join(ROOT, 'nfl', [summary], [])
        assert 'abbreviation' in join['team_key']
        assert join['team_sides_matched'] == 1
        assert join['unmatched_examples'] == ['WSH'], (
            'ESPN and nflverse do not spell every club the same way, and '
            'that is the finding')

    def test_college_basketball_joins_through_the_logo_id(self):
        keys = probe.our_team_keys(ROOT, 'cbb')
        assert len(keys) > 300
        espn_id = next(iter(keys))
        summary = {'ok': True, 'competitor_ids': [espn_id, '999999'],
                   'competitor_abbreviations': [], 'counts': {}}
        join = probe.measure_join(ROOT, 'cbb', [summary], [])
        assert join['team_sides_matched'] == 1
        assert join['unmatched_examples'] == ['999999']


class TestTheReportReads:
    def test_a_probe_report_renders(self, tmp_path):
        requester = FakeRequester({
            ('events', '2024'): events_page(['1']),
            ('summary', '1'): football_summary(),
            ('scoreboard', '20240928'): {'events': [{
                'id': '1', 'date': '2024-09-28T16:00Z',
                'status': {'type': {'state': 'post'}},
                'competitions': [{'competitors': [
                    {'id': '2306', 'team': {'abbreviation': 'KU'}}]}]}]},
        })
        league = probe.probe_league(requester, ROOT, 'cfb', [2024], 1,
                                    ['20240928'], 0, probe.random.Random(1))
        league['coverage'] = probe.coverage_table(league)
        report = {
            'ran_at': '2026-12-06T00:00:00Z',
            'requests': requester.stats(),
            'request_log': requester.log,
            'leagues': {'cfb': league},
            'headline': {'cfb': {
                'label': 'College football', 'games_answered': 1,
                'games_asked': 1, 'seasons_enumerated': 1, 'seasons_asked': 1,
                'first_season_with_plays': 2024,
                'first_season_with_player_box': 2024,
                'first_season_with_win_probability': 2024,
                'first_season_with_participants': 2024,
                'median_summary_bytes': 2048, 'rate_limited': 0,
                'team_join': league['join']}},
        }
        text = render.render(report)
        assert 'ESPN feed probe' in text
        assert 'College football' in text
        assert '20240928 1 events' in text
        assert PLAY_TEXT not in text


class TestTheWorkflowRunsTheProbeAndWritesNothing:
    def test_the_workflow_asks_for_read_only_access(self):
        yaml = pytest.importorskip('yaml')
        path = ROOT / '.github' / 'workflows' / 'espn-feed-probe.yml'
        spec = yaml.safe_load(path.read_text())
        assert spec['permissions'] == {'contents': 'read'}
        steps = spec['jobs']['probe']['steps']
        runs = ' '.join(step.get('run', '') for step in steps)
        assert 'scripts/probe_espn_feeds.py' in runs
        assert 'git ' not in runs and 'publish' not in runs, (
            'a probe must not commit or publish anything')
