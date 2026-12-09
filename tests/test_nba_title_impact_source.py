"""The impact pilot reading our own table instead of ESPN's Parquet.

The reason this exists is a calibration problem, not a refactor. Every
Conqueror and EAN measurement in `reports/nba_titles/` stands on the eight
seasons ESPN's archive carries, and both rules are flagged because eight
seasons cannot settle a career-defining threshold. Our own
`player_net_points` holds an ESTIMATED grade for every appearance back to
2001-02, in the same unit, and the pilot could not see it.

So what is under test is that the rows handed to `impact.season_trial` are
the archive's own shapes, that the estimated seasons are included and
NAMED as estimated, and that the season-level grades of 1973-74 onward --
which are one a season and cannot answer a question about playoff games --
stay out.

Each test was checked against the mutation that breaks it.
"""

import json
import sqlite3

import pytest

from src.nba import store
from src.nba.titles import impact, impact_source

PLAYER, OTHER = 'nba:espn:player:1966', 'nba:espn:player:3975'
HOME, AWAY = 'nba:espn:team:1', 'nba:espn:team:2'
HOME_NBA, AWAY_NBA = '1610612737', '1610612738'


def database(tmp_path, seasons=((2020, 'espn-net-points'),
                                (2005, 'estimated-box'))):
    connection = store.connect(tmp_path / 'nba.db')
    for key, team_id in (('nba:espn:team:1', 1), ('nba:espn:team:2', 2)):
        connection.execute(
            'INSERT INTO team (team_key, team_id, name) VALUES (?, ?, ?)',
            (key, team_id, f'Club {team_id}'))
    for key, name in ((PLAYER, 'A Player'), (OTHER, 'B Player')):
        connection.execute(
            'INSERT INTO person (person_key, athlete_id, full_name)'
            ' VALUES (?, ?, ?)', (key, int(key.rsplit(':', 1)[-1]), name))
    for season, evidence in seasons:
        for index, kind in ((0, 'regular'), (1, 'postseason')):
            provider = f'{season}{index:04d}'
            game_key = f'nba:espn:game:{provider}'
            connection.execute(
                'INSERT INTO game (game_key, provider_id, season,'
                ' season_label, season_type, game_date, home_team_key,'
                ' away_team_key, home_team_id, away_team_id, home_points,'
                ' away_points, completed, rateable)'
                " VALUES (?, ?, ?, ?, ?, ?, 'nba:espn:team:1',"
                " 'nba:espn:team:2', 1, 2, 110, 100, 1, 1)",
                (game_key, provider, season,
                 f'{season - 1}-{season % 100:02d}', kind,
                 f'{season}-01-{index + 1:02d}'))
            # FIVE A SIDE, 48 minutes each. `impact.inspect_games`
            # rejects a game whose two sides do not each add to a full
            # team's floor time, which is the guard that catches a
            # half-loaded box score, and a one-man fixture trips it.
            for team, home, first in ((HOME_NBA, 1, 100), (AWAY_NBA, 0, 200)):
                for seat in range(5):
                    source = str(first + seat)
                    person = (PLAYER if source == '100'
                              else OTHER if source == '200'
                              else f'nba:espn:player:{source}')
                    if person not in (PLAYER, OTHER):
                        connection.execute(
                            'INSERT OR IGNORE INTO person (person_key,'
                            ' athlete_id, full_name) VALUES (?, ?, ?)',
                            (person, int(source), f'Player {source}'))
                    connection.execute(
                        'INSERT INTO player_net_points (person_key,'
                        ' game_key, season, source_player_id,'
                        ' source_game_id, source_team_id, home, played,'
                        ' seconds_played, offense_net_points,'
                        ' defense_net_points, offense_team_possessions,'
                        " defense_team_possessions, resolved_by, evidence)"
                        " VALUES (?, ?, ?, ?, ?, ?, ?, 1, 2880, 6.0,"
                        " -2.0, 60.0, 40.0, 'name', ?)",
                        (person, game_key, season, source, provider, team,
                         home, evidence))
    connection.commit()
    return connection


class TestWhichSeasonsTheTableOffers:
    def test_every_season_with_an_appearance_grade(self, tmp_path):
        connection = database(tmp_path)
        assert impact_source.seasons(connection) == [2005, 2020]

    def test_a_season_level_grade_is_not_offered(self, tmp_path):
        # 1973-74 to 2000-01 are graded ONCE for the whole season
        # (src/nba/season_impact.py). This pilot counts PLAYOFF GAMES, and
        # a season with no graded playoff game cannot answer that however
        # good its season number is.
        connection = database(tmp_path)
        connection.execute(
            'INSERT INTO player_season_impact (person_key, season,'
            ' source_player_id, source_name, offense_grade, defense_grade,'
            " exposure, resolved_by) VALUES (?, 1986, '1', 'A Player',"
            " 2.0, 1.0, 4900.0, 'historical')", (PLAYER,))
        connection.commit()
        assert impact_source.seasons(connection) == [2005, 2020]
        assert impact_source.season_inputs(connection, 1986) is None

    def test_the_tier_is_named_and_the_weakest_wins(self, tmp_path):
        connection = database(tmp_path)
        assert impact_source.evidence_of(connection, 2020) \
            == 'espn-net-points'
        assert impact_source.evidence_of(connection, 2005) == 'estimated-box'
        assert impact_source.evidence_of(connection, 1999) is None
        # A season somehow holding two tiers is reported as the WEAKER,
        # because that is what a reader of the result has to be told.
        connection.execute(
            "UPDATE player_net_points SET evidence = 'estimated-box' "
            'WHERE season = 2020 AND source_player_id = ?', ('104',))
        connection.commit()
        assert impact_source.evidence_of(connection, 2020) == 'estimated-box'


class TestTheRowsHandedToTheMeasurement:
    def test_the_schedule_and_the_grades_name_clubs_the_same_way(self,
                                                                  tmp_path):
        # OUR OWN KEYS, because for seventeen of the twenty-four seasons
        # there is no source id at all: `player_impact` writes the literal
        # 'estimated' into all three, deliberately. A run that keyed on
        # them found ONE CLUB in the league and refused 2001-02.
        connection = database(tmp_path)
        rows = impact_source.schedule(connection, 2005)
        assert [row['game_type'] for row in rows] \
            == ['regular_season', 'playoffs']
        assert rows[0]['home_team_id'] == HOME
        assert rows[0]['away_team_id'] == AWAY
        assert rows[0]['game_id'] == 'nba:espn:game:20050000'
        # And the grades name the same two, or the game has no sides.
        sides = {row['team_id'] for row in impact_source.grades(
            connection, 2005)}
        assert sides == {HOME, AWAY}

    def test_an_estimated_season_has_no_source_id_to_key_on(self, tmp_path):
        # The defect this module was rewritten for, pinned: the string
        # 'estimated' is what `player_impact` stores, and it is the same
        # string for every man and every club.
        connection = database(tmp_path)
        connection.execute(
            "UPDATE player_net_points SET source_player_id = 'estimated',"
            " source_team_id = 'estimated', source_game_id = 'estimated'"
            " WHERE season = 2005")
        connection.commit()
        rows = impact_source.grades(connection, 2005)
        assert {row['team_id'] for row in rows} == {HOME, AWAY}
        assert len({row['player_id'] for row in rows}) == 10

    def test_the_grades_carry_real_booleans(self, tmp_path):
        # SQLite keeps these as 1 and 0, and `impact.inspect_games` reads
        # a game's two sides off `row["home"] is True` wherever the
        # schedule does not name them. A 1 is not True to an identity
        # test. The schedule this module builds DOES name them, so nothing
        # breaks today -- which is why the shape is pinned here rather
        # than left for the next reader to find out the hard way.
        connection = database(tmp_path)
        rows = impact_source.grades(connection, 2005)
        assert [row['home'] for row in rows[:5]] == [True] * 5
        assert [row['home'] for row in rows[5:10]] == [False] * 5
        assert all(row['played'] is True for row in rows)
        assert rows[0]['o_net_pts'] == 6.0
        assert rows[0]['d_team_poss'] == 40.0
        assert PLAYER in {row['player_id'] for row in rows[:5]}
        assert OTHER in {row['player_id'] for row in rows[5:10]}

    def test_the_measurement_accepts_them_unchanged(self, tmp_path):
        # The whole point: the same `season_trial` that reads Parquet.
        connection = database(tmp_path)
        schedule, grades, tier = impact_source.season_inputs(connection, 2005)
        games, _, rejected, _ = impact.inspect_games(schedule, grades)
        assert len(games) == 2
        assert rejected == {}
        assert tier == 'estimated-box'


class TestTheScriptsWiderSample:
    def crosswalk(self, tmp_path):
        path = tmp_path / 'crosswalk.csv'
        path.write_text('nba_id,person_key,player\n'
                        f'1966,{PLAYER},A Player\n'
                        f'3975,{OTHER},B Player\n', encoding='utf-8')
        return path

    def baseline(self, tmp_path):
        path = tmp_path / 'baseline.csv'
        path.write_text('person_key,norm\n', encoding='utf-8')
        return path

    def test_it_measures_every_stored_season_and_says_which_is_estimated(
            self, tmp_path):
        from scripts import backtest_nba_gm_impact as script
        connection = database(tmp_path)
        summary = script.pilot(
            None, tmp_path / 'out', self.crosswalk(tmp_path),
            self.baseline(tmp_path), [2005, 2020], database=connection)
        assert summary['source'] == 'database'
        # NAMED PER SEASON. A cutoff fitted on estimated grades is a
        # cutoff fitted on estimated grades.
        assert summary['evidence_by_season'] == {
            '2005': 'estimated-box', '2020': 'espn-net-points'}
        rows = (tmp_path / 'out' / 'sensitivity.csv').read_text(
            encoding='utf-8')
        assert 'estimated-box' in rows and 'espn-net-points' in rows

    def test_the_default_is_every_season_the_source_has(self, tmp_path):
        # A default naming 2019-2026 would silently measure eight seasons
        # out of twenty-four when pointed at the database.
        from scripts import backtest_nba_gm_impact as script
        connection = database(tmp_path)
        connection.close()
        code = script.main([
            '--db', str(tmp_path / 'nba.db'),
            '--output', str(tmp_path / 'out'),
            '--crosswalk', str(self.crosswalk(tmp_path)),
            '--baseline', str(self.baseline(tmp_path))])
        assert code is None
        summary = json.loads(
            (tmp_path / 'out' / 'impact_summary.json').read_text(
                encoding='utf-8'))
        assert sorted(summary['evidence_by_season']) == ['2005', '2020']

    def test_one_source_or_the_other_and_never_both(self, tmp_path):
        from scripts import backtest_nba_gm_impact as script
        for argv in ([], ['--source', str(tmp_path), '--db',
                          str(tmp_path / 'nba.db')]):
            with pytest.raises(SystemExit):
                script.main(argv + ['--output', str(tmp_path / 'out'),
                                    '--crosswalk',
                                    str(self.crosswalk(tmp_path)),
                                    '--baseline',
                                    str(self.baseline(tmp_path))])

    def test_a_season_the_table_has_no_grade_for_raises(self, tmp_path):
        from scripts import backtest_nba_gm_impact as script
        connection = database(tmp_path)
        with pytest.raises(ValueError) as raised:
            script.pilot(None, tmp_path / 'out', self.crosswalk(tmp_path),
                         self.baseline(tmp_path), [1999],
                         database=connection)
        assert '1999' in str(raised.value)


class TestTheCrosswalkComesOutOfTheGrades:
    def test_the_join_is_the_identity_map_with_the_names_on_it(self,
                                                               tmp_path):
        # The CSV the Parquet path needs is not in this repository, and it
        # is the single reason the committed impact results cannot be
        # reproduced from a checkout. This path has no such file to lose:
        # the grades are keyed by person already, and what the crosswalk
        # adds is the NAME a report prints.
        connection = database(tmp_path)
        resolved, ambiguous = impact_source.crosswalk(connection)
        assert ambiguous == []
        found = {row['nba_id']: row['player'] for row in resolved}
        assert found[PLAYER] == 'A Player'
        assert found[OTHER] == 'B Player'
        assert len(found) == 10
        assert all(row['nba_id'] == row['person_key'] for row in resolved)

    def test_the_schema_will_not_let_a_grade_outlive_its_person(self,
                                                                tmp_path):
        # Which is why the crosswalk's join can be an inner one without
        # losing a grade: `player_net_points.person_key` is a real foreign
        # key and `store.connect` turns the constraint on. Exercised, not
        # assumed -- "nothing went missing" passes with the pragma off too.
        connection = database(tmp_path)
        with pytest.raises(sqlite3.IntegrityError):
            connection.execute(
                'DELETE FROM person WHERE person_key = ?', (OTHER,))

    def test_the_script_needs_no_crosswalk_file_with_a_database(self,
                                                                tmp_path):
        from scripts import backtest_nba_gm_impact as script
        connection = database(tmp_path)
        baseline = tmp_path / 'baseline.csv'
        baseline.write_text('person_key,norm\n', encoding='utf-8')
        summary = script.pilot(None, tmp_path / 'out2', None, baseline,
                               [2005, 2020], database=connection)
        assert summary['crosswalk_source'] == 'player_net_points'
        assert summary['crosswalk_sha256'] is None
        assert summary['crosswalk_people'] == 10

    def test_a_crosswalk_is_still_required_with_a_snapshot(self, tmp_path):
        from scripts import backtest_nba_gm_impact as script
        baseline = tmp_path / 'baseline.csv'
        baseline.write_text('person_key,norm\n', encoding='utf-8')
        with pytest.raises(SystemExit):
            script.main(['--source', str(tmp_path),
                         '--output', str(tmp_path / 'out3'),
                         '--baseline', str(baseline)])


class TestAThinSeasonIsRankedAndBounded:
    def baseline(self, tmp_path):
        path = tmp_path / 'baseline.csv'
        path.write_text('person_key,norm\n', encoding='utf-8')
        return path

    def test_a_season_short_of_its_own_schedule_is_ranked_and_bounded(self, tmp_path):
        """It used to be set aside, and sixteen of twenty-four were.

        A season two games short of 1,230 is not a reason to publish no
        ranking for it. The whole schedule goes to `season_trial`, so the
        ungraded game arrives REJECTED rather than absent, our own box
        scores bound what it might have held, and the season is ranked
        with its cutoff bounded instead of thrown away.
        """
        from scripts import backtest_nba_gm_impact as script
        connection = database(tmp_path)
        # A scheduled game nothing graded, which is the real defect.
        connection.execute(
            'INSERT INTO game (game_key, provider_id, season,'
            ' season_label, season_type, game_date, home_team_key,'
            ' away_team_key, home_team_id, away_team_id, home_points,'
            ' away_points, completed, rateable)'
            " VALUES ('nba:espn:game:20059999', '20059999', 2005,"
            " '2004-05', 'regular', '2005-01-09', ?, ?, 1, 2, 99, 98,"
            ' 1, 1)', (HOME, AWAY))
        connection.commit()
        summary = script.pilot(
            None, tmp_path / 'out', None, self.baseline(tmp_path),
            [2005, 2020], database=connection)
        # The shortfall is still named -- a reader has to know how thin a
        # season was -- but the season is no longer set aside.
        assert summary['incomplete_seasons'] == {'2005': 1}
        assert summary['bounded_seasons'] == [2005]
        assert summary['evaluated_seasons'] == [2020]
        rows = list(csv_rows(tmp_path / 'out' / 'season_coverage.csv'))
        thin = next(row for row in rows if row['season'] == '2005')
        assert thin['rank_status'] == 'bounded'
        assert thin['rejected_regular_games'] == '1'
        # And the tier is still named, because a bounded season is still a
        # season somebody will ask about.
        assert thin['evidence'] == 'estimated-box'

    def test_a_complete_season_is_still_evaluated_and_not_bounded(self, tmp_path):
        """The flag must not turn every season into a bounded one."""
        from scripts import backtest_nba_gm_impact as script
        connection = database(tmp_path)
        summary = script.pilot(
            None, tmp_path / 'out2', None, self.baseline(tmp_path),
            [2005, 2020], database=connection)
        assert summary['incomplete_seasons'] == {}
        assert summary['bounded_seasons'] == []
        assert summary['evaluated_seasons'] == [2005, 2020]


def csv_rows(path):
    import csv
    with path.open(encoding='utf-8', newline='') as file:
        return list(csv.DictReader(file))


class TestOurOwnBoxScoresBoundTheUngradedGames:
    """`missing_sample_bound` needs a ceiling; `person_game` is the nearest."""

    def logged(self, connection, season=2005):
        """The same appearances, in `person_game`, where the grades are not.

        The shared fixture stores grades only. These are our own box
        scores, which exist for a game whether anything graded it or not
        -- which is the whole reason they can bound an ungraded one.
        """
        rows = connection.execute(
            'SELECT person_key, game_key, team_key FROM player_net_points'
            ' WHERE season = ?', (season,)).fetchall()
        for row in rows:
            stage = connection.execute(
                'SELECT season_type, game_date FROM game WHERE game_key = ?',
                (row['game_key'],)).fetchone()
            connection.execute(
                'INSERT INTO person_game (person_key, game_key, season,'
                ' season_type, game_date, team_key, opponent_key,'
                ' home_away, played, started, minutes) VALUES (?, ?, ?, ?,'
                " ?, ?, ?, 'home', 1, 1, 48.0)",
                (row['person_key'], row['game_key'], season,
                 stage['season_type'], stage['game_date'],
                 row['team_key'] or HOME,
                 AWAY if (row['team_key'] or HOME) == HOME else HOME))
        connection.commit()
        return connection

    def test_participation_comes_back_in_minutes_for_regular_games_only(self, tmp_path):
        from src.nba.titles import impact_source
        connection = self.logged(database(tmp_path))
        rows = impact_source.official_logs(connection, 2005)
        # The fixture logs a regular game AND a playoff game; only the
        # regular one bounds a regular-season sample.
        assert {row['game_id'] for row in rows} == {'nba:espn:game:20050000'}
        assert rows, 'the fixture logs appearances'
        assert {row['min'] for row in rows} == {48.0}
        assert all(isinstance(row['min'], float) for row in rows)
        # Every row names a game, a player and a club, which is what
        # missing_sample_bound reads.
        assert all(row['game_id'] and row['player_id'] and row['team_id']
                   for row in rows)

    def test_a_did_not_play_is_not_participation(self, tmp_path):
        from src.nba.titles import impact_source
        connection = self.logged(database(tmp_path))
        before = len(impact_source.official_logs(connection, 2005))
        connection.execute(
            'UPDATE person_game SET played = 0 WHERE season = 2005')
        connection.commit()
        assert impact_source.official_logs(connection, 2005) == []
        assert before > 0

    def test_the_whole_schedule_is_wider_than_the_graded_part(self, tmp_path):
        from src.nba.titles import impact_source
        connection = database(tmp_path)
        connection.execute(
            'INSERT INTO game (game_key, provider_id, season,'
            ' season_label, season_type, game_date, home_team_key,'
            ' away_team_key, home_team_id, away_team_id, home_points,'
            ' away_points, completed, rateable)'
            " VALUES ('nba:espn:game:20059999', '20059999', 2005,"
            " '2004-05', 'regular', '2005-01-09', ?, ?, 1, 2, 99, 98,"
            ' 1, 1)', (HOME, AWAY))
        connection.commit()
        graded = impact_source.schedule(connection, 2005)
        whole = impact_source.schedule(connection, 2005, graded_only=False)
        assert len(whole) == len(graded) + 1
        added = {row['game_id'] for row in whole} - {row['game_id']
                                                     for row in graded}
        assert added == {'nba:espn:game:20059999'}


def test_the_coverage_table_reaches_stdout_and_not_only_a_csv(tmp_path, capsys):
    """A run whose seasons came back unranked must be diagnosable from the log.

    The CSVs go to RUNNER_TEMP and a step summary is not in the job log,
    so a coverage table that only reached a file cost a whole Actions run
    to read.
    """
    from scripts import backtest_nba_gm_impact as script
    baseline = tmp_path / 'baseline.csv'
    baseline.write_text('person_key,norm\n', encoding='utf-8')
    connection = database(tmp_path)
    script.pilot(None, tmp_path / 'out', None, baseline, [2005, 2020],
                 database=connection)
    printed = capsys.readouterr().out
    assert 'season_coverage' in printed
    lines = [line for line in printed.splitlines()
             if line.startswith('{"season"')]
    assert len(lines) == 2
    seasons = [json.loads(line)['season'] for line in lines]
    assert seasons == [2005, 2020]
    # The fields a reader needs to tell why a season ranked or did not.
    first = json.loads(lines[0])
    for key in ('rank_status', 'playoff_status', 'eligible_players',
                'rejected_regular_games', 'elite_grade_upper'):
        assert key in first


def test_the_expected_count_ignores_an_unplayed_fixture_too(tmp_path):
    """It has to match `schedule`, or the guard refuses every season.

    2019-20 has three regular fixtures that were scheduled and never
    played. Counting them asked the grades to cover a game the league
    abandoned, and the run died on "1059 graded regular games of 1062".
    """
    from src.nba.titles import impact_source
    connection = database(tmp_path)
    before = impact_source.expected(connection, 2005)
    connection.execute(
        'INSERT INTO game (game_key, provider_id, season, season_label,'
        ' season_type, game_date, home_team_key, away_team_key,'
        ' home_team_id, away_team_id, completed, rateable)'
        " VALUES ('nba:espn:game:20059997', '20059997', 2005, '2004-05',"
        " 'regular', '2005-04-09', ?, ?, 1, 2, 0, 1)", (HOME, AWAY))
    connection.commit()
    assert impact_source.expected(connection, 2005) == before


def test_an_unplayed_fixture_is_not_an_ungraded_game(tmp_path):
    """A season in progress has a schedule, not a shortfall.

    Without the `completed` filter the whole schedule of 2026-27 arrived
    with its unplayed fixtures in it, and 889 of them read as games
    nothing had graded.
    """
    from src.nba.titles import impact_source
    connection = database(tmp_path)
    connection.execute(
        'INSERT INTO game (game_key, provider_id, season, season_label,'
        ' season_type, game_date, home_team_key, away_team_key,'
        ' home_team_id, away_team_id, completed, rateable)'
        " VALUES ('nba:espn:game:20059998', '20059998', 2005, '2004-05',"
        " 'regular', '2005-04-09', ?, ?, 1, 2, 0, 1)", (HOME, AWAY))
    connection.commit()
    whole = impact_source.schedule(connection, 2005, graded_only=False)
    assert 'nba:espn:game:20059998' not in {row['game_id'] for row in whole}


def test_the_rejection_reasons_are_tallied_to_stdout(tmp_path, capsys):
    """"997 of 1,230 rejected" is not a finding; the reason is."""
    from scripts import backtest_nba_gm_impact as script
    baseline = tmp_path / 'baseline.csv'
    baseline.write_text('person_key,norm\n', encoding='utf-8')
    connection = database(tmp_path)
    connection.execute(
        'INSERT INTO game (game_key, provider_id, season, season_label,'
        ' season_type, game_date, home_team_key, away_team_key,'
        ' home_team_id, away_team_id, home_points, away_points,'
        ' completed, rateable)'
        " VALUES ('nba:espn:game:20059999', '20059999', 2005, '2004-05',"
        " 'regular', '2005-01-09', ?, ?, 1, 2, 99, 98, 1, 1)",
        (HOME, AWAY))
    connection.commit()
    script.pilot(None, tmp_path / 'out', None, baseline, [2005],
                 database=connection)
    printed = capsys.readouterr().out
    assert 'rejection_reasons' in printed
    after = printed.split('rejection_reasons', 1)[1]
    tally = [json.loads(line) for line in after.splitlines() if line.strip()]
    assert len(tally) == 1
    # The ungraded game has no grades on either side, so the gate that
    # catches it is the one that looks for both clubs' floor time.
    assert tally[0] == {'season': 2005,
                        'regular_season:missing_or_unexpected_team': 1}
