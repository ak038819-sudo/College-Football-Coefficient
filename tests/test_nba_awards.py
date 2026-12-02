"""The career honours: what resolves to a person, and what is refused.

Every test here calls the real functions against a real database. The lesson
this repository keeps relearning is that a test asserting on source text
passes while the code is broken, so nothing below greps the module -- and
`main()` is driven too, because an NBA module whose functions were all
tested has reached main with a broken entry point twice.
"""

import json

import pytest

from src.nba import awards, identity, store


def person_row(connection, athlete_id, name, *, born=None, first=None,
               last=None):
    connection.execute(
        'INSERT INTO person (person_key, athlete_id, full_name,'
        ' date_of_birth, first_season, last_season)'
        ' VALUES (?, ?, ?, ?, ?, ?)',
        (identity.entity_key('player', athlete_id), athlete_id, name, born,
         first, last))
    connection.commit()


@pytest.fixture()
def connection(tmp_path):
    held = store.connect(tmp_path / 'nba.db')
    yield held
    held.close()


def body_of(rows):
    return json.dumps([
        {'PLAYER / COACH': row[0], 'AWARD': row[1], 'YEAR': str(row[2]),
         'TEAM': row[3] if len(row) > 3 else 'Some Club'}
        for row in rows]).encode()


class Response:
    def __init__(self, body, status=200):
        self._body = body
        self.status = status

    def read(self, size=None):
        return self._body if size is None else self._body[:size]

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


class TestWhatTheFileMustCarry:
    def test_a_good_file_parses_to_named_fields(self):
        rows = awards.parse(body_of([
            ('Shai Gilgeous-Alexander', 'Most Valuable Player', 2025,
             'Oklahoma City Thunder')]))
        assert rows == [dict(name='Shai Gilgeous-Alexander',
                             award='Most Valuable Player', year=2025,
                             team='Oklahoma City Thunder')]

    def test_a_renamed_column_names_what_went_and_what_arrived(self):
        # THE ONE FAILURE THAT MUST NOT LOOK LIKE AN EMPTY LEAGUE. A parser
        # that shrugged at a renamed column would publish an archive in
        # which nobody had ever won anything.
        with pytest.raises(awards.AwardsError) as caught:
            awards.parse(json.dumps([{'player': 'A Man', 'honour': 'MVP',
                                      'season': '2025'}]).encode())
        message = str(caught.value)
        assert "'PLAYER / COACH'" in message and "'AWARD'" in message
        assert "'player'" in message and "'honour'" in message

    def test_a_year_that_is_not_a_year_is_refused(self):
        with pytest.raises(awards.AwardsError) as caught:
            awards.parse(body_of([('A Man', 'All-Star', 'lots')]))
        assert 'not a year' in str(caught.value)

    def test_a_year_out_of_range_is_refused(self):
        # 1946 is before the first season the file carries, and a row dated
        # earlier is a parsing accident, not basketball.
        with pytest.raises(awards.AwardsError):
            awards.parse(body_of([('A Man', 'All-Star', 1946)]))

    def test_a_row_with_no_player_or_no_award_is_refused(self):
        with pytest.raises(awards.AwardsError) as caught:
            awards.parse(body_of([('', 'All-Star', 2025)]))
        assert 'names no player' in str(caught.value)

    def test_something_that_is_not_json_is_refused(self):
        with pytest.raises(awards.AwardsError) as caught:
            awards.parse(b'<!doctype html><title>Not found</title>')
        assert 'not JSON' in str(caught.value)

    def test_an_empty_list_is_refused(self):
        with pytest.raises(awards.AwardsError):
            awards.parse(b'[]')


class TestWhatTheFetchRefuses:
    def test_the_user_agent_names_this_archive(self):
        seen = {}

        def opener(request, timeout=None):
            seen['agent'] = request.get_header('User-agent')
            return Response(b'[]')

        awards.fetch(opener=opener)
        assert 'elocast-nba' in seen['agent']

    def test_a_404_fails_at_once_and_is_not_retried(self):
        from urllib.error import HTTPError
        calls = []

        def opener(request, timeout=None):
            calls.append(1)
            raise HTTPError(awards.AWARDS_URL, 404, 'gone', {}, None)

        with pytest.raises(awards.AwardsError) as caught:
            awards.fetch(opener=opener, sleep=lambda _: None)
        assert 'HTTP 404' in str(caught.value)
        assert len(calls) == 1

    def test_a_503_backs_off_and_then_succeeds(self):
        from urllib.error import HTTPError
        waits, calls = [], []

        def opener(request, timeout=None):
            calls.append(1)
            if len(calls) < 3:
                raise HTTPError(awards.AWARDS_URL, 503, 'busy', {}, None)
            return Response(b'[1]')

        assert awards.fetch(opener=opener, sleep=waits.append) == b'[1]'
        assert len(calls) == 3
        # The curve doubles rather than sleeping the same two seconds twice.
        assert waits == [awards.BACKOFF_SECONDS, awards.BACKOFF_SECONDS * 2]

    def test_an_empty_body_is_refused(self):
        with pytest.raises(awards.AwardsError) as caught:
            awards.fetch(opener=lambda request, timeout=None: Response(b''),
                         sleep=lambda _: None)
        assert 'empty' in str(caught.value)

    def test_an_oversized_body_is_refused_rather_than_read(self):
        big = b'x' * (awards.MAX_BYTES + 1)
        with pytest.raises(awards.AwardsError) as caught:
            awards.fetch(opener=lambda request, timeout=None: Response(big),
                         sleep=lambda _: None)
        assert 'larger than expected' in str(caught.value)


class TestTheNameRules:
    def test_a_suffix_is_kept_by_the_strict_name(self):
        # THE TRAP. Fold the suffix away and Gary Payton II becomes his
        # father, who has the awards; every badge of the father's would then
        # be ambiguous or, worse, land on the son.
        assert awards.strict_name('Gary Payton II') != \
            awards.strict_name('Gary Payton')
        assert awards.loose_name('Gary Payton II') == \
            awards.loose_name('Gary Payton')

    def test_accents_and_punctuation_are_folded(self):
        assert awards.strict_name('Luka Dončić') == 'lukadoncic'
        assert awards.strict_name('Shai Gilgeous-Alexander') == \
            awards.strict_name('Shai Gilgeous Alexander')

    def test_a_bracketed_birth_year_is_split_off(self):
        assert awards.split_birth_year('Chris Smith (1970)') == \
            ('Chris Smith', '1970')
        assert awards.split_birth_year('Chris Smith') == ('Chris Smith', None)


class TestResolvingOneRow:
    def index(self, connection):
        return awards.people_index(connection)

    def test_one_man_of_that_name_resolves_by_name(self, connection):
        person_row(connection, 1966, 'LeBron James', first=2004, last=2027)
        person, how = awards.resolve_one(
            dict(name='LeBron James', award='Most Valuable Player',
                 year=2013), *self.index(connection))
        assert person['person_key'].endswith(':1966')
        assert how == 'name'

    def test_a_suffix_the_archive_does_not_write_falls_back(self, connection):
        person_row(connection, 7, 'Jaren Jackson', first=2019, last=2027)
        person, how = awards.resolve_one(
            dict(name='Jaren Jackson Jr.', award='All-Star', year=2023),
            *self.index(connection))
        assert person['person_key'].endswith(':7')
        assert how == 'name without suffix'

    def test_the_father_is_not_given_the_sons_honour(self, connection):
        person_row(connection, 10, 'Gary Payton', first=2002, last=2007)
        person_row(connection, 11, 'Gary Payton II', first=2017, last=2027)
        person, how = awards.resolve_one(
            dict(name='Gary Payton', award='Hall of Fame', year=2013),
            *self.index(connection))
        assert person['person_key'].endswith(':10')
        assert how == 'name'

    def test_a_bracketed_birth_year_settles_two_of_one_name(self, connection):
        person_row(connection, 20, 'Chris Smith', born='1970-04-01',
                   first=2002, last=2004)
        person_row(connection, 21, 'Chris Smith', born='1990-07-02',
                   first=2013, last=2014)
        person, how = awards.resolve_one(
            dict(name='Chris Smith (1970)', award='All-Star', year=2003),
            *self.index(connection))
        assert person['person_key'].endswith(':20')
        assert how == 'name and birth year'

    def test_a_birth_year_we_do_not_have_does_not_rule_a_man_out(
            self, connection):
        # A person of ours with no date of birth recorded must not be
        # eliminated by a field we do not hold: the filter is applied only
        # when it leaves somebody.
        person_row(connection, 30, 'Dee Brown', first=2002, last=2003)
        person, how = awards.resolve_one(
            dict(name='Dee Brown (1968)', award='All-Star', year=2002),
            *self.index(connection))
        assert person['person_key'].endswith(':30')
        assert how == 'name'

    def test_the_season_settles_what_the_name_cannot(self, connection):
        person_row(connection, 40, 'Glen Rice', first=2002, last=2004)
        person_row(connection, 41, 'Glen Rice', first=2014, last=2016)
        person, how = awards.resolve_one(
            dict(name='Glen Rice', award='All-Star', year=2003),
            *self.index(connection))
        assert person['person_key'].endswith(':40')
        assert how == 'name and season'

    def test_two_men_whose_spans_both_hold_the_year_are_quarantined(
            self, connection):
        person_row(connection, 50, 'A Man', first=2002, last=2020)
        person_row(connection, 51, 'A Man', first=2010, last=2024)
        person, why = awards.resolve_one(
            dict(name='A Man', award='All-Star', year=2015),
            *self.index(connection))
        assert person is None
        assert why == 'ambiguous name'

    def test_somebody_this_archive_never_carried_is_quarantined(
            self, connection):
        person_row(connection, 60, 'A Man', first=2002, last=2020)
        person, why = awards.resolve_one(
            dict(name='Bob Cousy', award='Hall of Fame', year=1971),
            *self.index(connection))
        assert person is None
        assert why == 'no archive player of that name'


class TestResolvingTheWholeFile:
    def test_a_repeat_in_one_season_is_counted_not_collapsed(self,
                                                            connection):
        # The source says Player of the Week twice because he won it twice.
        # A key of person, award and season alone would keep one of them.
        person_row(connection, 70, 'A Man', first=2024, last=2026)
        rows = awards.parse(body_of([
            ('A Man', 'Player of the Week', 2025),
            ('A Man', 'Player of the Week', 2025),
            ('A Man', 'Player of the Week', 2026)]))
        stored, unresolved = awards.resolve(rows,
                                            *awards.people_index(connection))
        assert unresolved == []
        assert [one['occurrence'] for one in stored] == [1, 2, 1]

    def test_the_team_is_kept_as_written_and_nothing_is_derived_from_it(
            self, connection):
        # The source's README documents wrong teams and one was found on
        # first reading, so this is a citation, never a join.
        person_row(connection, 80, 'Victor Wembanyama', first=2024, last=2027)
        rows = awards.parse(body_of([
            ('Victor Wembanyama', 'Rookie of the Year', 2024,
             'Toronto Raptors')]))
        stored, _ = awards.resolve(rows, *awards.people_index(connection))
        assert stored[0]['team_name'] == 'Toronto Raptors'


class TestStoringThem:
    def test_both_tables_are_written_and_counted(self, connection):
        person_row(connection, 90, 'A Man', first=2002, last=2020)
        rows = awards.parse(body_of([
            ('A Man', 'Most Valuable Player', 2010),
            ('Bob Cousy', 'Hall of Fame', 1971)]))
        stored, unresolved = awards.resolve(rows,
                                            *awards.people_index(connection))
        written = awards.replace_all(connection, stored, unresolved)
        assert written == dict(stored=1, quarantined=1)
        assert awards.coverage(connection) == dict(
            awards=1, people=1, kinds=1, quarantined=1)

    def test_running_it_twice_leaves_the_same_rows(self, connection):
        person_row(connection, 91, 'A Man', first=2002, last=2020)
        rows = awards.parse(body_of([('A Man', 'All-Star', 2010)]))
        stored, unresolved = awards.resolve(rows,
                                            *awards.people_index(connection))
        awards.replace_all(connection, stored, unresolved)
        awards.replace_all(connection, stored, unresolved)
        assert awards.coverage(connection)['awards'] == 1

    def test_a_row_the_source_has_withdrawn_goes(self, connection):
        person_row(connection, 92, 'A Man', first=2002, last=2020)
        index = awards.people_index(connection)
        first = awards.resolve(
            awards.parse(body_of([('A Man', 'All-Star', 2010)])), *index)
        awards.replace_all(connection, *first)
        second = awards.resolve(
            awards.parse(body_of([('A Man', 'All-Star', 2011)])), *index)
        awards.replace_all(connection, *second)
        held = connection.execute(
            'SELECT season FROM person_award').fetchall()
        assert [row['season'] for row in held] == [2011]


class TestTheWholeIngest:
    def test_it_fetches_resolves_stores_and_reports(self, connection):
        person_row(connection, 100, 'A Man', first=2002, last=2020)
        body = body_of([('A Man', 'Most Valuable Player', 2010),
                        ('A Man', 'All-Star', 2011),
                        ('Bob Cousy', 'Hall of Fame', 1971)])
        report = awards.ingest(
            connection, opener=lambda request, timeout=None: Response(body))
        assert report['seen'] == 3
        assert report['stored'] == 2
        assert report['people'] == 1
        assert report['kinds'] == 2
        assert report['reasons'] == {'no archive player of that name': 1}
        # The snapshot is what says where these came from and when.
        row = connection.execute(
            "SELECT kind, source, rows_seen FROM snapshot "
            "WHERE kind = 'awards'").fetchone()
        assert row['source'] == awards.AWARDS_URL
        assert row['rows_seen'] == 3

    def test_the_summary_names_the_quarantine_reasons(self, connection):
        person_row(connection, 101, 'A Man', first=2002, last=2020)
        body = body_of([('A Man', 'All-Star', 2011),
                        ('Bob Cousy', 'Hall of Fame', 1971)])
        report = awards.ingest(
            connection, opener=lambda request, timeout=None: Response(body))
        text = awards.summarise(report)
        assert '1 resolved to 1 people' in text
        assert 'no archive player of that name' in text


class TestTheEntryPoint:
    def test_main_refuses_a_database_with_no_people(self, tmp_path, capsys):
        # A module the refresh invokes needs a test that INVOKES it: two NBA
        # modules have reached main with a working library and a broken
        # `main()` because every test drove the functions under it.
        assert awards.main(['--db', str(tmp_path / 'nba.db')]) == 1
        assert 'no people' in capsys.readouterr().out

    def test_main_loads_a_file_from_a_url_it_is_given(self, tmp_path,
                                                     capsys):
        path = tmp_path / 'awards.json'
        path.write_bytes(body_of([('A Man', 'All-Star', 2011)]))
        held = store.connect(tmp_path / 'nba.db')
        person_row(held, 102, 'A Man', first=2002, last=2020)
        held.close()
        assert awards.main(['--db', str(tmp_path / 'nba.db'),
                            '--url', path.as_uri()]) == 0
        assert '1 rows read, 1 resolved' in capsys.readouterr().out


class TestTheCalendarAwards:
    def test_the_undated_honours_are_not_seasons(self):
        # A Hall of Fame row is dated by the induction, so a page that drew
        # Carmelo Anthony's 2025 row as "2024-25" would be wrong about the
        # one fact the badge exists to state.
        assert 'Hall of Fame' in awards.CALENDAR_AWARDS
        assert 'NBA Top-75' in awards.CALENDAR_AWARDS
        assert 'Olympic Gold' in awards.CALENDAR_AWARDS
        assert 'Most Valuable Player' not in awards.CALENDAR_AWARDS
        assert 'All-Star' not in awards.CALENDAR_AWARDS


class TestWhatTheExportCarries:
    """`people_export`'s side: the honours reach a player's own file."""

    def honoured(self, connection, athlete_id, rows):
        from src.nba import people_export
        person_row(connection, athlete_id, 'A Man', first=2024, last=2026)
        connection.executemany(
            'INSERT INTO person_award (person_key, award, season, occurrence,'
            ' resolved_by) VALUES (?, ?, ?, ?, ?)',
            [(identity.entity_key('player', athlete_id), award, season,
              occurrence, 'name')
             for award, season, occurrence in rows])
        connection.commit()
        return people_export.awards(connection)

    def test_a_players_honours_are_newest_first(self, connection):
        found = self.honoured(connection, 110, [
            ('All-Star', 2024, 1), ('Most Valuable Player', 2026, 1),
            ('All-Star', 2026, 1)])
        key = identity.entity_key('player', 110)
        # Newest season first, which is the order a career is drawn in.
        assert found[key] == [['All-Star', 2026],
                              ['Most Valuable Player', 2026],
                              ['All-Star', 2024]]

    def test_a_repeat_appears_once_per_occurrence(self, connection):
        found = self.honoured(connection, 111, [
            ('Player of the Week', 2025, 1), ('Player of the Week', 2025, 2)])
        key = identity.entity_key('player', 111)
        assert found[key] == [['Player of the Week', 2025],
                              ['Player of the Week', 2025]]

    def test_a_database_without_the_table_reports_no_layer(self, tmp_path):
        from src.nba import people_export
        import sqlite3
        # A database from before schema 6. The layer is absent, which is a
        # fact to report rather than an error to raise -- and absent must
        # not read as "he won nothing".
        path = tmp_path / 'old.db'
        held = sqlite3.connect(path)
        held.row_factory = sqlite3.Row
        held.execute('CREATE TABLE person (person_key TEXT)')
        assert people_export.awards(held) == {}
        held.close()

    def test_a_player_with_no_honour_gains_no_key(self, connection):
        from src.nba import people_export
        self.honoured(connection, 112, [('All-Star', 2025, 1)])
        person_row(connection, 113, 'Nobody', first=2024, last=2026)
        found = people_export.awards(connection)
        assert identity.entity_key('player', 113) not in found
