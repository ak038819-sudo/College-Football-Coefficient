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

import pytest

from src.nba import store
from src.nba.titles import impact, impact_source

PLAYER, OTHER = 'nba:espn:player:1966', 'nba:espn:player:3975'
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
    def test_the_schedule_carries_the_sources_club_ids(self, tmp_path):
        # NOT ESPN's. The pilot matches a game's two sides against the
        # `team_id` on each grade row, and those are the NBA's own: an
        # ESPN integer there would match neither side and the game would
        # be rejected.
        connection = database(tmp_path)
        rows = impact_source.schedule(connection, 2005)
        assert [row['game_type'] for row in rows] \
            == ['regular_season', 'playoffs']
        assert rows[0]['home_team_id'] == HOME_NBA
        assert rows[0]['away_team_id'] == AWAY_NBA
        assert rows[0]['game_id'] == '20050000'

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
        assert rows[0]['player_id'] == '100'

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
    def test_the_join_is_already_in_the_table(self, tmp_path):
        # The CSV the Parquet path needs is not in this repository, and it
        # is the single reason the committed impact results cannot be
        # reproduced from a checkout. The database already holds the join.
        connection = database(tmp_path)
        resolved, ambiguous = impact_source.crosswalk(connection)
        assert ambiguous == []
        found = {row['nba_id']: row['person_key'] for row in resolved}
        assert found['100'] == PLAYER
        assert found['200'] == OTHER
        assert len(found) == 10
        assert resolved[0]['player'] == 'A Player'

    def test_one_source_id_resolved_to_two_men_is_refused(self, tmp_path):
        # It cannot happen through `net_points`, which keys on the pair.
        # A crosswalk that silently kept one of the two would file a
        # career under the wrong man and raise nothing, so it is dropped
        # and named instead.
        connection = database(tmp_path)
        connection.execute(
            "UPDATE player_net_points SET source_player_id = '100' "
            "WHERE source_player_id = '200'")
        connection.commit()
        resolved, ambiguous = impact_source.crosswalk(connection)
        assert ambiguous == ['100']
        assert '100' not in {row['nba_id'] for row in resolved}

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
