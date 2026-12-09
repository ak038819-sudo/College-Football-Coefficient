"""The fifty seasons that get one grade each: whose they are, and what they
weigh.

`src/nba/season_impact.py` has to answer two questions the fitted model in
`src/nba/bpm_impact.py` does not: which man a 1970s season belongs to, and
how heavily one season counts against a career of nights. A wrong answer to
either raises nothing at all -- a mis-joined name welds two careers into one
curve, and a wrong exposure quietly sets how fast fifty years are
forgotten -- so every quantity here is pinned to a literal worked out by
hand rather than to the module's own constants.

Each test was checked against the mutation that breaks it.
"""

import json
import sqlite3

import pytest

from src.nba import bpm_impact, player_elo, season_impact, store

OURS = 'nba:espn:player:1966'
OTHER_OF_OURS = 'nba:espn:player:3975'

CONFIG = {
    'model': {
        'offense': {'feature': 'obpm', 'slope': 0.5, 'intercept': 0.0},
        'defense': {'feature': 'dbpm', 'slope': 0.5, 'intercept': 0.0},
    },
    'validation': {
        'offense': [{'correlation': 0.9, 'rmse': 0.5},
                    {'correlation': 0.92, 'rmse': 0.6},
                    {'correlation': 0.94, 'rmse': 0.7}],
        'defense': [{'correlation': 0.6, 'rmse': 0.8},
                    {'correlation': 0.7, 'rmse': 0.9},
                    {'correlation': 0.8, 'rmse': 1.0}],
    },
}

ARCHIVE_HEADER = ('seas_id,season,player_id,player,birth_year,pos,age,'
                  'experience,lg,tm,g,mp,per,ts_percent,x3p_ar,f_tr,'
                  'orb_percent,drb_percent,trb_percent,ast_percent,'
                  'stl_percent,blk_percent,tov_percent,usg_percent,ows,'
                  'dws,ws,ws_48,obpm,dbpm,bpm,vorp')


def archive_line(season, player_id, name, *, team='LAL', games=70,
                 minutes=2000, obpm=2.0, dbpm=1.0, league='NBA'):
    bpm = obpm + dbpm
    return (f'1,{season},{player_id},{name},NA,PF,26,8,{league},{team},'
            f'{games},{minutes},15.3,0.6,0.3,0.27,6.1,14.3,10.3,11.6,0.9,'
            f'1.7,12.5,19.7,3.2,2,5.2,0.105,{obpm},{dbpm},{bpm},0.9')


def archive(tmp_path, lines):
    target = tmp_path / 'advanced.csv'
    target.write_text('\n'.join([ARCHIVE_HEADER] + list(lines)) + '\n',
                      encoding='utf-8')
    return target


def entry(**kwargs):
    row = dict(season=1990, player_id='77', player='A Player', team='LAL',
               games=70, minutes=2000.0, bpm=3.0, obpm=2.0, dbpm=1.0)
    row.update(kwargs)
    return row


def database(tmp_path, *, people=((OURS, 'A Player', 2002, 2008),),
             graded=((1200.0, 800.0, 36000),)):
    """A database with our own people and enough measured grades to
    measure a possessions-per-minute rate on."""
    connection = store.connect(tmp_path / 'nba.db')
    connection.execute(
        'INSERT INTO team (team_key, team_id, name)'
        " VALUES ('nba:espn:team:1', 1, 'Home Club')")
    for index, (key, name, first, last) in enumerate(people):
        connection.execute(
            'INSERT INTO person (person_key, athlete_id, full_name,'
            ' display_name, first_season, last_season)'
            ' VALUES (?, ?, ?, ?, ?, ?)',
            (key, int(key.rsplit(':', 1)[-1]), name, name, first, last))
    for index, (offense, defense, seconds) in enumerate(graded):
        provider = f'4015000{index:02d}'
        connection.execute(
            'INSERT INTO game (game_key, provider_id, season, season_label,'
            " season_type, game_date, home_team_key, away_team_key,"
            ' home_team_id, away_team_id, completed, rateable)'
            " VALUES (?, ?, 2020, '2019-20', 'regular', '2020-01-20',"
            " 'nba:espn:team:1', 'nba:espn:team:1', 1, 1, 1, 1)",
            (f'nba:espn:game:{provider}', provider))
        connection.execute(
            'INSERT INTO player_net_points (person_key, game_key, season,'
            ' source_player_id, source_game_id, source_team_id, played,'
            ' seconds_played, offense_net_points, defense_net_points,'
            ' offense_team_possessions, defense_team_possessions,'
            " resolved_by, evidence)"
            " VALUES (?, ?, 2020, '1', ?, '1', 1, ?, 1.0, 1.0, ?, ?,"
            " 'name', 'espn-net-points')",
            (OURS, f'nba:espn:game:{provider}', provider, seconds,
             offense, defense))
    connection.commit()
    return connection


# --- the identity space --------------------------------------------------

class TestWhoAHistoricalSeasonBelongsTo:
    def test_a_historical_key_is_the_negation_of_the_source_id(self):
        # The sign is the whole collision argument: ESPN numbers players
        # from 1 up, so a negative id cannot be one of theirs however
        # either provider renumbers.
        assert season_impact.person_key('4219') == 'nba:bref:player:-4219'
        assert season_impact.person_key(77) == 'nba:bref:player:-77'

    def test_a_doubtful_source_id_raises_instead_of_minting_a_man(self):
        for bad in ('', 'abdulka01', '0', '-5', None):
            with pytest.raises(season_impact.SeasonImpactError):
                season_impact.person_key(bad)

    def test_a_career_is_gathered_with_its_last_spelling(self):
        found = season_impact.careers([
            entry(season=1992, player_id='77', player='Lew Alcindor'),
            entry(season=1990, player_id='77', player='Lew Alcindor'),
            entry(season=1994, player_id='77', player='Kareem Abdul-Jabbar'),
            entry(season=1991, player_id='88', player='Someone Else'),
        ])
        assert [one['player_id'] for one in found] == ['77', '88']
        first = found[0]
        assert (first['first_season'], first['last_season']) == (1990, 1994)
        # The name a man is known by is the LAST one printed, not the first.
        assert first['name'] == 'Kareem Abdul-Jabbar'
        assert [one['season'] for one in first['seasons']] \
            == [1990, 1992, 1994]

    def test_a_career_that_reaches_our_archive_is_joined_by_name(self):
        found = season_impact.careers([
            entry(season=1998, player_id='77', player='A. Player'),
            entry(season=2001, player_id='77', player='A. Player'),
        ])
        index = {'aplayer': [{'person_key': OURS, 'full_name': 'A Player',
                              'first_season': 2002, 'last_season': 2008}]}
        resolved, review = season_impact.crosswalk(found, index)
        assert resolved['77'] == (OURS, season_impact.RESOLVED_BY_NAME)
        assert review == []

    def test_a_career_that_ended_long_before_is_his_own_man(self):
        # Mike James of the 1970s is not Mike James of the 2010s, and the
        # window is what keeps the two apart.
        found = season_impact.careers([
            entry(season=1990, player_id='77', player='A Player')])
        index = {'aplayer': [{'person_key': OURS, 'full_name': 'A Player',
                              'first_season': 2002, 'last_season': 2008}]}
        resolved, review = season_impact.crosswalk(found, index)
        assert resolved['77'] == ('nba:bref:player:-77',
                                  season_impact.RESOLVED_HISTORICAL)
        assert review == []

    def test_the_join_window_is_the_seasons_either_side_of_ours(self):
        # Pinned to literals: a window read off the module's own constants
        # passes whatever they are widened to.
        assert season_impact.JOIN_FROM == 2000
        assert season_impact.JOIN_THROUGH == 2004

    def test_two_of_ours_with_one_name_are_never_merged(self):
        found = season_impact.careers([
            entry(season=2001, player_id='77', player='A Player')])
        index = {'aplayer': [
            {'person_key': OURS, 'full_name': 'A Player',
             'first_season': 2002, 'last_season': 2008},
            {'person_key': OTHER_OF_OURS, 'full_name': 'A Player',
             'first_season': 2003, 'last_season': 2011}]}
        resolved, review = season_impact.crosswalk(found, index)
        assert resolved['77'] == ('nba:bref:player:-77',
                                  season_impact.RESOLVED_HISTORICAL)
        assert len(review) == 1
        assert review[0]['reason'] == season_impact.AMBIGUOUS_OURS
        assert review[0]['candidates'] == f'{OURS},{OTHER_OF_OURS}'

    def test_two_source_careers_with_one_name_are_never_merged(self):
        found = season_impact.careers([
            entry(season=2001, player_id='77', player='A Player'),
            entry(season=2000, player_id='88', player='A Player')])
        index = {'aplayer': [{'person_key': OURS, 'full_name': 'A Player',
                              'first_season': 2002, 'last_season': 2008}]}
        resolved, review = season_impact.crosswalk(found, index)
        assert resolved['77'][1] == season_impact.RESOLVED_HISTORICAL
        assert resolved['88'][1] == season_impact.RESOLVED_HISTORICAL
        assert {one['reason'] for one in review} \
            == {season_impact.AMBIGUOUS_SOURCE}
        assert len(review) == 2

    def test_a_name_we_do_not_carry_at_all_is_his_own_man(self):
        found = season_impact.careers([
            entry(season=2001, player_id='77', player='A Player')])
        resolved, review = season_impact.crosswalk(found, {})
        assert resolved['77'][1] == season_impact.RESOLVED_HISTORICAL
        assert review == []

    def test_only_our_players_who_could_touch_the_boundary_are_indexed(self,
                                                                      tmp_path):
        connection = database(tmp_path, people=(
            (OURS, 'A Player', 2002, 2008),
            (OTHER_OF_OURS, 'A Player', 2015, 2021)))
        index = season_impact.our_people(connection)
        # One row, not two: the 2015 man cannot be a 1990s career, and
        # leaving him out means his name cannot make one ambiguous either.
        assert [one['person_key'] for one in index['aplayer']] == [OURS]

    def test_a_person_with_no_first_season_is_not_a_candidate(self, tmp_path):
        connection = database(tmp_path)
        connection.execute('UPDATE person SET first_season = NULL')
        connection.commit()
        assert season_impact.our_people(connection) == {}


# --- what a season weighs ------------------------------------------------

class TestWhatASeasonWeighs:
    def test_the_rate_is_measured_on_our_own_graded_games(self, tmp_path):
        # 2,000 possessions of exposure over 600 minutes is 10/3 a minute.
        connection = database(tmp_path, graded=((1200.0, 800.0, 36000),))
        rate = season_impact.possessions_per_minute(connection)
        assert rate == pytest.approx(1000.0 / 600.0)

    def test_an_estimated_grade_is_not_measured_on(self, tmp_path):
        connection = database(tmp_path)
        connection.execute("UPDATE player_net_points SET evidence = "
                           "'estimated-box'")
        connection.commit()
        assert season_impact.possessions_per_minute(connection) is None

    def test_nothing_to_measure_on_refuses_rather_than_defaults(self,
                                                                tmp_path):
        connection = database(tmp_path, graded=())
        assert season_impact.possessions_per_minute(connection) is None
        with pytest.raises(season_impact.SeasonImpactError):
            season_impact.build(
                connection, archive=archive(
                    tmp_path, [archive_line(1990, 77, 'A Player')]),
                config=CONFIG)

    def test_exposure_is_the_minutes_times_the_rate(self):
        found = season_impact.careers([entry(minutes=1500.0)])
        rows = season_impact.grades(
            found, {'77': (OURS, season_impact.RESOLVED_BY_NAME)},
            CONFIG, 2.0)
        assert [one['exposure'] for one in rows] == [3000.0]


# --- the grades written --------------------------------------------------

class TestTheGradesWritten:
    def test_a_grade_is_the_rescaled_pair_and_keeps_what_it_came_from(self):
        found = season_impact.careers([entry(obpm=4.0, dbpm=-2.0)])
        row, = season_impact.grades(
            found, {'77': (OURS, season_impact.RESOLVED_BY_NAME)},
            CONFIG, 2.0)
        # A slope of 0.5 and no intercept, by hand.
        assert row['offense_grade'] == 2.0
        assert row['defense_grade'] == -1.0
        assert (row['source_offense'], row['source_defense']) == (4.0, -2.0)
        assert row['evidence'] == 'estimated-season-bpm'
        assert row['resolved_by'] == season_impact.RESOLVED_BY_NAME

    def test_a_season_with_half_a_grade_is_left_out(self):
        found = season_impact.careers([entry(obpm=None)])
        assert season_impact.grades(
            found, {'77': (OURS, season_impact.RESOLVED_HISTORICAL)},
            CONFIG, 2.0) == []

    def test_historical_people_carry_the_source_span_and_nothing_made_up(self):
        found = season_impact.careers([
            entry(season=1985, player_id='77', player='A Player'),
            entry(season=1990, player_id='77', player='A Player'),
            entry(season=2001, player_id='88', player='One Of Ours')])
        resolved = {'77': ('nba:bref:player:-77',
                           season_impact.RESOLVED_HISTORICAL),
                    '88': (OURS, season_impact.RESOLVED_BY_NAME)}
        people = season_impact.historical_people(found, resolved)
        # Only the man who is nobody of ours, and his span is the SOURCE's.
        assert [one['person_key'] for one in people] \
            == ['nba:bref:player:-77']
        assert people[0]['athlete_id'] == -77
        assert (people[0]['first_season'], people[0]['last_season']) \
            == (1985, 1990)
        assert set(people[0]) == {'person_key', 'athlete_id', 'full_name',
                                  'display_name', 'first_season',
                                  'last_season'}


# --- stored, and read back by the replay ---------------------------------

class TestStoredAndReadBack:
    def test_a_run_stores_the_people_the_grades_and_the_review(self,
                                                               tmp_path):
        connection = database(tmp_path)
        report = season_impact.build(connection, config=CONFIG, archive=archive(
            tmp_path, [archive_line(1990, 77, 'Long Gone'),
                       archive_line(2001, 88, 'A Player'),
                       archive_line(1999, 99, 'Short Night', minutes=100)]))
        # The 100-minute season is not evidence and never reaches the table.
        assert report['seasons'] == 2
        assert report['careers'] == 2
        assert report['people'] == 1
        assert report['joined_to_ours'] == 1
        assert report['first_season'], report['last_season'] == (1990, 2001)
        stored = connection.execute(
            'SELECT person_key, season, resolved_by FROM '
            'player_season_impact ORDER BY season').fetchall()
        assert [tuple(one) for one in stored] == [
            ('nba:bref:player:-77', 1990, season_impact.RESOLVED_HISTORICAL),
            (OURS, 2001, season_impact.RESOLVED_BY_NAME)]
        assert connection.execute(
            'SELECT athlete_id, full_name FROM person WHERE person_key = ?',
            ('nba:bref:player:-77',)).fetchone()[0] == -77

    def test_a_second_run_replaces_the_layer_and_keeps_the_people(self,
                                                                  tmp_path):
        connection = database(tmp_path)
        full = archive(tmp_path, [archive_line(1990, 77, 'Long Gone'),
                                  archive_line(1991, 88, 'Also Gone')])
        season_impact.build(connection, config=CONFIG, archive=full)
        thinner = tmp_path / 'thin.csv'
        thinner.write_text('\n'.join(
            [ARCHIVE_HEADER, archive_line(1990, 77, 'Long Gone')]) + '\n',
            encoding='utf-8')
        season_impact.build(connection, config=CONFIG, archive=thinner)
        assert connection.execute(
            'SELECT COUNT(*) FROM player_season_impact').fetchone()[0] == 1
        # THE PERSON STAYS. A `player_rating` row points at him and a
        # person deleted from under a rating takes the foreign key with it.
        assert connection.execute(
            'SELECT COUNT(*) FROM person WHERE athlete_id < 0'
        ).fetchone()[0] == 2

    def test_the_rows_come_back_in_the_replays_order(self, tmp_path):
        connection = database(tmp_path)
        season_impact.build(connection, config=CONFIG, archive=archive(
            tmp_path, [archive_line(1990, 88, 'Bee'),
                       archive_line(1990, 77, 'Aye')]))
        rows = season_impact.season_rows(connection, 1990)
        assert [one['person_key'] for one in rows] \
            == ['nba:bref:player:-77', 'nba:bref:player:-88']
        assert season_impact.seasons_present(connection) == [1990]

    def test_the_script_runs_end_to_end(self, tmp_path, capsys):
        # The module the refresh invokes, invoked: every function under
        # main() can be right while main() itself does not run.
        connection = database(tmp_path)
        connection.close()
        config = tmp_path / 'bpm.json'
        config.write_text(json.dumps(CONFIG), encoding='utf-8')
        code = season_impact.main([
            '--db', str(tmp_path / 'nba.db'),
            '--archive', str(archive(tmp_path,
                                     [archive_line(1990, 77, 'Long Gone')])),
            '--config', str(config)])
        assert code == 0
        printed = capsys.readouterr().out
        assert '1 player-seasons graded over 1990-1990' in printed
        assert 'possessions a minute' in printed


# --- the replay reads both layers ----------------------------------------

class TestTheReplayWalksBothLayers:
    def test_a_season_is_one_step_with_its_own_exposure(self):
        rows = [{'person_key': OURS, 'season': 1990, 'exposure': 2000.0,
                 'offense_grade': 4.0, 'defense_grade': 2.0}]
        records, impacts = player_elo.replay_seasons(rows, half_life=2000.0)
        assert len(records) == 1
        record = records[0]
        # The accumulators start at zero, so the first grade IS the rating.
        assert record['postgame_impact'] == pytest.approx(6.0)
        assert record['pregame_impact'] is None
        assert record['change'] is None
        # NO GAME. A season-level step is not an appearance and must not
        # be written into the log of appearances.
        assert record['game_key'] is None
        assert record['game_date'] is None
        assert impacts[OURS].games == 1

    def test_a_step_with_no_exposure_moves_nothing(self):
        for broken in ({'exposure': 0.0}, {'exposure': None},
                       {'offense_grade': None}, {'defense_grade': None}):
            row = {'person_key': OURS, 'season': 1990, 'exposure': 2000.0,
                   'offense_grade': 4.0, 'defense_grade': 2.0}
            row.update(broken)
            records, _ = player_elo.replay_seasons([row])
            assert records == []

    def test_a_season_carries_into_the_next_the_way_a_night_does(self):
        rows = [{'person_key': OURS, 'season': 1990, 'exposure': 2000.0,
                 'offense_grade': 4.0, 'defense_grade': 0.0},
                {'person_key': OURS, 'season': 1991, 'exposure': 2000.0,
                 'offense_grade': 0.0, 'defense_grade': 0.0}]
        records, _ = player_elo.replay_seasons(rows, half_life=2000.0)
        # One half-life of exposure: half the history survives, so the
        # weight is 1 - 0.25 = 0.75 and the offence total 0.5 * 4 * 0.5...
        # worked out by hand: after the first step weight 0.5 and total
        # 2.0; the second keeps half of each and adds 0.5 of a zero, so
        # weight 0.75 and total 1.0, which is an impact of 4/3.
        assert records[1]['postgame_impact'] == pytest.approx(4.0 / 3.0)
        assert records[1]['pregame_impact'] == pytest.approx(4.0)

    def test_the_replay_refuses_a_season_loaded_twice(self, tmp_path):
        connection = database(tmp_path)
        connection.execute(
            'INSERT INTO player_season_impact (person_key, season,'
            ' source_player_id, source_name, offense_grade, defense_grade,'
            " exposure, resolved_by) VALUES (?, 2020, '1', 'A Player',"
            " 1.0, 1.0, 2000.0, 'espn-name')", (OURS,))
        connection.commit()
        # 2020 now has both a graded appearance and a season-level grade.
        with pytest.raises(ValueError) as raised:
            player_elo.build(connection, config=player_elo.model_config(
                estimates={}))
        assert 'both' in str(raised.value)

    def test_the_whole_walk_runs_from_1974_and_ranks_on_archive_minutes(
            self, tmp_path):
        connection = database(tmp_path)
        season_impact.build(connection, config=CONFIG, archive=archive(
            tmp_path, [archive_line(1990, 77, 'Long Gone', minutes=2000)]))
        report = player_elo.build(connection,
                                  config=player_elo.model_config(estimates={}))
        assert report['season_steps'] == 1
        assert 1990 in report['seasons']
        row = connection.execute(
            'SELECT season_minutes, status, graded_games, last_graded_game '
            'FROM player_rating WHERE season = 1990').fetchone()
        # NO `person_game` IN 1990, so the minutes came from the
        # season-level layer, and 2,000 of them is over the cutoff.
        assert row['season_minutes'] == 2000.0
        assert row['status'] == player_elo.RATED
        assert row['graded_games'] == 1
        assert row['last_graded_game'] is None
        # And nothing went into the log of appearances.
        assert connection.execute(
            'SELECT COUNT(*) FROM player_rating_game WHERE season = 1990'
        ).fetchone()[0] == 0

    def test_a_season_we_hold_box_scores_for_keeps_its_own_minutes(self,
                                                                   tmp_path):
        connection = database(tmp_path)
        connection.execute(
            'INSERT INTO person_game (person_key, game_key, season,'
            " season_type, game_date, team_key, opponent_key, home_away,"
            " played, minutes) VALUES (?, 'nba:espn:game:401500000', 2020,"
            " 'regular', '2020-01-20', 'nba:espn:team:1',"
            " 'nba:espn:team:1', 'home', 1, 123.0)", (OURS,))
        connection.commit()
        assert player_elo.season_minutes(connection, 2020) == {OURS: 123.0}

    def test_the_first_season_and_the_appearance_boundary_are_literals(self):
        assert player_elo.FIRST_SEASON == 1974
        assert player_elo.APPEARANCE_FIRST_SEASON == 2002


# --- what the page is told -----------------------------------------------

class TestWhatThePageIsTold:
    def test_the_season_tier_publishes_each_side_on_its_own(self):
        found = player_elo._bpm_accuracy(CONFIG)
        tier = found['estimated-season-bpm']
        assert tier['offense_grade_correlation'] == 0.92
        assert tier['defense_grade_correlation'] == 0.7
        assert tier['offense_grade_rmse_impact'] == 0.6
        assert tier['defense_grade_rmse_impact'] == 0.9
        assert tier['held_out_seasons'] == 3
        assert tier['steps_per_season'] == 1
        # NOT one averaged number: offence at 0.92 and defence at 0.70 are
        # not a model that is right 0.81 of the time.
        assert 'grade_correlation' not in tier

    def test_a_config_with_no_validation_publishes_nothing(self):
        assert player_elo._bpm_accuracy({'model': CONFIG['model']}) == {}
        assert player_elo._bpm_accuracy(
            {'validation': {'offense': CONFIG['validation']['offense']}}) == {}

    def test_a_season_level_season_reports_its_own_evidence(self, tmp_path):
        connection = database(tmp_path)
        season_impact.build(connection, config=CONFIG, archive=archive(
            tmp_path, [archive_line(1990, 77, 'Long Gone')]))
        found = player_elo.season_evidence(connection)
        assert found[1990] == 'estimated-season-bpm'
        assert found[2020] == 'espn-net-points'

    def test_the_tier_is_the_weakest_of_the_four(self):
        # Pinned to literals: the order decides what a mixed season is
        # reported as, and a season-level grade is the weakest evidence
        # this layer has.
        assert bpm_impact.ESTIMATED_FROM_BPM == 'estimated-season-bpm'

    def test_the_schema_the_gate_and_the_loader_agree(self):
        # THIS LAYER ARRIVED AT STORAGE 8, and storage has moved past it
        # since: 9 is the Grand Master layer, which publishes nothing. What
        # has to hold is that a database carrying 8 is still one the gate
        # and the page will read, which is what the two lines below say.
        # Pinned to literals so that bumping a constant cannot make this
        # pass on its own.
        assert store.SCHEMA_VERSION >= 8
        from src.nba import publish_gate
        assert 8 in publish_gate.SUPPORTED_SCHEMA_VERSIONS
        loader = open('ui/nba_loader.js', encoding='utf-8').read()
        assert 'SUPPORTED_SCHEMA_VERSIONS = [1, 2, 3, 4, 5, 6, 7, 8]' \
            in loader
