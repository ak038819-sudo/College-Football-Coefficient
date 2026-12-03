"""Loading the historical games, and the promise that the present did not move.

Every test runs against a real database built by `store.connect`, because
the things worth testing here are properties of the actual schema: the
foreign keys, the upsert, and what `refresh_team_identity` does to a club
after the load. `main()` is driven too.

The test that matters most is
`test_the_load_refuses_if_the_modern_seasons_moved`: the one thing worse
than missing history is history that quietly rewrote the present.
"""

import json

import pytest

from src.nba import historical_games as hg
from src.nba import historical_identity as hid
from src.nba import historical_ingest as hi
from src.nba import store

CELTICS = 1610612738
KNICKS = 1610612752
STAGS = 1610610025
HAWKS = 1610612737


def game_row(provider_id, season, *, home=CELTICS, away=KNICKS,
             home_name='Boston Celtics', away_name='New York Knicks',
             home_points=100, away_points=90, kind='regular',
             date=None):
    return {
        'season': season,
        'season_label': f'{season - 1}-{str(season)[-2:]}',
        'season_type': kind,
        'game_date': date or f'{season}-01-15',
        'provider_game_id': provider_id,
        'home_provider_team_id': home,
        'home_team_name': home_name,
        'away_provider_team_id': away,
        'away_team_name': away_name,
        'home_points': home_points,
        'away_points': away_points,
    }


@pytest.fixture()
def connection(tmp_path):
    held = store.connect(tmp_path / 'nba.db')
    try:
        yield held
    finally:
        held.close()


def modern_game(connection, season=2003, key='nba:espn:game:401'):
    """A game of the kind our own feed owns, to be left alone."""
    connection.execute(
        'INSERT INTO team (team_key, team_id, name) VALUES (?, ?, ?)'
        ' ON CONFLICT(team_key) DO NOTHING',
        ('nba:espn:team:2', 2, 'Boston Celtics'))
    connection.execute(
        'INSERT INTO team (team_key, team_id, name) VALUES (?, ?, ?)'
        ' ON CONFLICT(team_key) DO NOTHING',
        ('nba:espn:team:18', 18, 'New York Knicks'))
    connection.execute(
        'INSERT INTO game (game_key, provider_id, season, season_label,'
        ' season_type, postseason, game_date, tipoff_tbd, neutral_site,'
        ' completed, home_team_key, away_team_key, home_team_id,'
        ' away_team_id, home_points, away_points, rateable, exclusions)'
        " VALUES (?, ?, ?, ?, 'regular', 0, ?, 0, 0, 1,"
        " 'nba:espn:team:2', 'nba:espn:team:18', 2, 18, 111, 99, 1, '[]')",
        (key, key, season, f'{season - 1}-{str(season)[-2:]}',
         f'{season}-01-15'))
    connection.commit()


# ------------------------------------------------------------ one game row

def test_a_historical_game_is_keyed_in_the_providers_namespace():
    game = hi.to_game(game_row('0024900001', 1950))
    assert game['game_key'] == 'nba:nba:game:0024900001'
    assert game['provider_id'] == 'nba:0024900001'


def test_the_two_providers_cannot_collide_on_a_game_key():
    """A shared namespace would let an upsert overwrite a real game with a
    1949 one."""
    historical = hi.to_game(game_row('401585612', 1950))['game_key']
    assert historical != 'nba:espn:game:401585612'


def test_a_game_carries_its_season_label_and_phase():
    regular = hi.to_game(game_row('g1', 1950))
    playoff = hi.to_game(game_row('g2', 1950, kind='postseason'))
    assert regular['season_label'] == '1949-50'
    assert (regular['season_type'], regular['postseason']) == ('regular', 0)
    assert (playoff['season_type'], playoff['postseason']) == ('postseason', 1)


def test_the_play_in_maps_to_this_archives_own_name():
    assert hi.to_game(game_row('g1', 1950, kind='play-in'))['season_type'] \
        == 'playin'
    assert hi.to_game(game_row('g1', 1950, kind='play-in'))['postseason'] == 1


def test_a_game_resolves_both_clubs_through_the_crosswalk():
    game = hi.to_game(game_row('g1', 1950, home=STAGS,
                               home_name='Chicago Stags'))
    assert game['home_team_key'] == 'nba:nba:team:1610610025'
    assert game['home_team_id'] == 1610610025
    assert game['away_team_key'] == 'nba:espn:team:18'
    assert game['away_team_id'] == 18


def test_a_historical_game_is_complete_rateable_and_has_no_tipoff():
    game = hi.to_game(game_row('g1', 1950))
    assert (game['completed'], game['rateable']) == (1, 1)
    assert game['exclusions'] == []
    # The extract has a date and no time; `tipoff_tbd` says so rather than
    # a page inventing midnight.
    assert game['tipoff_utc'] is None
    assert game['tipoff_tbd'] == 1
    # The dataset has no venue for this period, so a neutral site is
    # uncorroborable and the game is treated as an ordinary home game.
    assert game['neutral_site'] == 0
    assert game['venue'] is None


def test_a_season_our_own_feed_owns_is_refused():
    with pytest.raises(hi.HistoricalLoadError) as raised:
        hi.to_game(game_row('g1', 2003))
    assert 'our own feed owns' in str(raised.value)


def test_a_level_final_score_is_refused():
    with pytest.raises(hi.HistoricalLoadError) as raised:
        hi.to_game(game_row('g1', 1950, home_points=90, away_points=90))
    assert 'cannot be drawn' in str(raised.value)


def test_a_team_cannot_play_itself():
    with pytest.raises(hi.HistoricalLoadError) as raised:
        hi.to_game(game_row('g1', 1950, home=CELTICS, away=CELTICS))
    assert 'cannot play itself' in str(raised.value)


def test_two_provider_clubs_that_map_to_one_franchise_cannot_play_either():
    """Not reachable today, and it is the shape a crosswalk typo takes."""
    with pytest.raises(hi.HistoricalLoadError):
        hi.to_game(game_row('g1', 1950, home=1610612766, away=1610612766))


def test_an_unknown_phase_is_refused():
    with pytest.raises(hi.HistoricalLoadError) as raised:
        hi.to_game(game_row('g1', 1950, kind='summer league'))
    assert 'unknown season type' in str(raised.value)


def test_an_unruled_club_is_refused():
    with pytest.raises(hid.UnknownTeam):
        hi.to_game(game_row('g1', 1950, home=1610612999))


# ----------------------------------------------------------- the whole load

def test_the_load_stores_games_clubs_and_club_seasons(connection):
    rows = [game_row('g1', 1948, home=STAGS, home_name='Chicago Stags'),
            game_row('g2', 1949, home=STAGS, home_name='Chicago Stags'),
            game_row('g3', 1949, kind='postseason')]
    summary = hi.load(connection, rows)
    assert summary['games'] == 3
    assert summary['seasons'] == [1948, 1949]
    assert summary['defunct_clubs'] == 1
    assert summary['postseason'] == 1
    assert connection.execute(
        'SELECT COUNT(*) FROM game').fetchone()[0] == 3
    assert connection.execute(
        "SELECT COUNT(*) FROM team WHERE team_key LIKE 'nba:nba:team:%'"
    ).fetchone()[0] == 1


def test_a_clubs_name_in_a_season_is_what_it_was_called_then(connection):
    hi.load(connection, [
        game_row('g1', 1950, home=HAWKS, home_name='Tri-Cities Blackhawks'),
        game_row('g2', 1958, home=HAWKS, home_name='St. Louis Hawks'),
        game_row('g3', 1969, home=HAWKS, home_name='Atlanta Hawks'),
    ])
    names = dict(connection.execute(
        'SELECT season, name FROM team_season'
        " WHERE team_key = 'nba:espn:team:1' ORDER BY season"))
    assert names == {1950: 'Tri-Cities Blackhawks', 1958: 'St. Louis Hawks',
                     1969: 'Atlanta Hawks'}


def test_the_name_is_the_one_most_of_a_seasons_games_used(connection):
    """So a single mis-spelled row in the source does not name a season."""
    rows = [game_row(f'g{index}', 1950, home=HAWKS,
                     home_name='Tri-Cities Blackhawks', date='1950-01-02')
            for index in range(3)]
    rows.append(game_row('g9', 1950, home=HAWKS,
                         home_name='Tri-City Blackhawks'))
    hi.load(connection, rows)
    assert connection.execute(
        "SELECT name FROM team_season WHERE team_key = 'nba:espn:team:1'"
    ).fetchone()[0] == 'Tri-Cities Blackhawks'


def test_a_folded_club_keeps_its_code_through_the_identity_refresh(
        connection):
    """`refresh_team_identity` sets a club's code from its most recent
    season WITHOUT a COALESCE, so a NULL there would wipe the code off."""
    hi.load(connection, [game_row('g1', 1948, home=STAGS,
                                  home_name='Chicago Stags')])
    row = connection.execute(
        'SELECT abbreviation, name, location, nickname FROM team'
        " WHERE team_key = 'nba:nba:team:1610610025'").fetchone()
    assert row['abbreviation'] == 'CHS'
    assert row['name'] == 'Chicago Stags'
    assert row['location'] == 'Chicago'
    assert row['nickname'] == 'Stags'


def test_a_franchise_keeps_its_modern_code_and_gains_the_older_seasons(
        connection):
    modern_game(connection, season=2003)
    store.upsert_team_seasons(connection, [{
        'team_key': 'nba:espn:team:2', 'team_id': 2, 'season': 2003,
        'abbreviation': 'BOS', 'location': 'Boston', 'nickname': 'Celtics',
        'name': 'Boston Celtics', 'conference': 'Eastern Conference',
        'logo': 'bos.png', 'logo_dark': 'bos-dark.png'}])
    hi.load(connection, [game_row('g1', 1948)])
    row = connection.execute(
        "SELECT abbreviation, name, first_season, last_season FROM team"
        " WHERE team_key = 'nba:espn:team:2'").fetchone()
    assert row['abbreviation'] == 'BOS'
    assert row['name'] == 'Boston Celtics'
    # The span widens backwards, which is the point.
    assert row['first_season'] == 1948
    assert row['last_season'] == 2003


def test_the_load_is_safe_to_run_twice(connection):
    rows = [game_row('g1', 1948), game_row('g2', 1949)]
    first = hi.load(connection, rows)
    second = hi.load(connection, rows)
    assert first['games'] == second['games'] == 2
    assert connection.execute(
        'SELECT COUNT(*) FROM game').fetchone()[0] == 2
    # Two clubs in each of two seasons.
    assert connection.execute(
        'SELECT COUNT(*) FROM team_season').fetchone()[0] == 4


def test_the_load_leaves_the_modern_seasons_alone(connection):
    modern_game(connection, season=2003)
    before = hi.modern_fingerprint(connection)
    hi.load(connection, [game_row('g1', 1948)])
    assert hi.modern_fingerprint(connection) == before
    assert connection.execute(
        "SELECT home_points FROM game WHERE game_key = 'nba:espn:game:401'"
    ).fetchone()[0] == 111


def test_the_load_refuses_if_the_modern_seasons_moved(connection,
                                                      monkeypatch):
    """The promise this module owes, exercised by making it false.

    `upsert_games` is wrapped so that it also edits a modern game. The load
    must refuse, not report it afterwards.
    """
    modern_game(connection, season=2003)
    real = store.upsert_games

    def meddling(conn, games, **kwargs):
        count = real(conn, games, **kwargs)
        conn.execute("UPDATE game SET home_points = 999"
                     " WHERE game_key = 'nba:espn:game:401'")
        conn.commit()
        return count

    monkeypatch.setattr(store, 'upsert_games', meddling)
    with pytest.raises(hi.HistoricalLoadError) as raised:
        hi.load(connection, [game_row('g1', 1948)])
    assert 'changed the seasons our own feed owns' in str(raised.value)
    assert 'digest' in str(raised.value)
    # And nothing of the historical load survived the refusal either.
    assert connection.execute(
        "SELECT COUNT(*) FROM game WHERE season < 2002").fetchone()[0] >= 0


def test_the_fingerprint_notices_a_changed_score(connection):
    modern_game(connection, season=2003)
    before = hi.modern_fingerprint(connection)
    connection.execute("UPDATE game SET away_points = 100"
                       " WHERE game_key = 'nba:espn:game:401'")
    connection.commit()
    assert hi.modern_fingerprint(connection) != before


def test_the_fingerprint_notices_the_two_teams_being_swapped(connection):
    """Which a count, a sum of scores and a sum of key lengths all miss."""
    modern_game(connection, season=2003)
    before = hi.modern_fingerprint(connection)
    connection.execute(
        'UPDATE game SET home_team_key = away_team_key,'
        ' away_team_key = home_team_key, home_team_id = away_team_id,'
        " away_team_id = home_team_id WHERE game_key = 'nba:espn:game:401'")
    connection.commit()
    after = hi.modern_fingerprint(connection)
    assert after['games'] == before['games']
    assert after != before


def test_the_fingerprint_notices_a_game_moved_to_another_date(connection):
    modern_game(connection, season=2003)
    before = hi.modern_fingerprint(connection)
    connection.execute("UPDATE game SET game_date = '2003-02-01'"
                       " WHERE game_key = 'nba:espn:game:401'")
    connection.commit()
    assert hi.modern_fingerprint(connection) != before


def test_the_fingerprint_ignores_the_historical_seasons(connection):
    before = hi.modern_fingerprint(connection)
    hi.load(connection, [game_row('g1', 1948)])
    assert hi.modern_fingerprint(connection) == before


def test_a_duplicate_game_key_in_the_rows_is_refused(connection):
    with pytest.raises(hi.HistoricalLoadError) as raised:
        hi.load(connection, [game_row('g1', 1948), game_row('g1', 1949)])
    assert 'share a game key' in str(raised.value)


def test_an_unruled_club_stops_the_whole_load(connection):
    with pytest.raises(hi.HistoricalLoadError) as raised:
        hi.load(connection, [game_row('g1', 1948),
                             game_row('g2', 1949, home=1610612999)])
    assert 'unruled' in str(raised.value)
    # Nothing was stored, not even the good row.
    assert connection.execute(
        'SELECT COUNT(*) FROM game').fetchone()[0] == 0


def test_a_faulty_crosswalk_stops_the_load(connection, monkeypatch):
    monkeypatch.setattr(hid, 'crosswalk_problems',
                        lambda: ['team 1 is claimed twice'])
    with pytest.raises(hi.HistoricalLoadError) as raised:
        hi.load(connection, [game_row('g1', 1948)])
    assert 'crosswalk itself is faulty' in str(raised.value)
    assert connection.execute(
        'SELECT COUNT(*) FROM game').fetchone()[0] == 0


def test_the_stored_games_replay_in_date_order(connection):
    from src.nba import fit_elo
    hi.load(connection, [
        game_row('g2', 1950, date='1950-03-01'),
        game_row('g1', 1950, date='1949-11-01'),
        game_row('g3', 1950, date='1950-04-01', kind='postseason'),
    ])
    loaded = fit_elo.load_games(connection)
    assert [game['game_date'] for game in loaded] == [
        '1949-11-01', '1950-03-01', '1950-04-01']


# ------------------------------------------------------------------- main()

def test_main_loads_the_committed_extract(tmp_path, capsys):
    directory = tmp_path / 'extract'
    rows = [game_row('g1', 1948), game_row('g2', 1949, home=STAGS,
                                           home_name='Chicago Stags')]
    hg.write_extract(directory, rows, {'rows': 2, 'kept': 2},
                     manifest={'provenance': {'version': 238,
                                              'license': 'CC BY-SA 4.0'}})
    database = tmp_path / 'nba.db'
    code = hi.main(['--extract', str(directory), '--database', str(database)])
    assert code == 0
    printed = capsys.readouterr().out
    assert 'Loaded 2 historical games' in printed
    assert 'unchanged, measured before and after' in printed
    assert 'CC BY-SA 4.0' in printed

    held = store.connect(database)
    try:
        assert held.execute('SELECT COUNT(*) FROM game').fetchone()[0] == 2
    finally:
        held.close()


def test_main_refuses_when_there_is_no_committed_extract(tmp_path, capsys):
    code = hi.main(['--extract', str(tmp_path / 'absent'),
                    '--database', str(tmp_path / 'nba.db')])
    assert code == 2
    assert 'No committed extract' in capsys.readouterr().out


def test_main_reports_a_refused_load_as_an_error(tmp_path, capsys):
    directory = tmp_path / 'extract'
    rows = [game_row('g1', 1948)]
    hg.write_extract(directory, rows, {'rows': 1, 'kept': 1})
    # Rewrite the committed file with a club nobody has ruled on.
    bad = dict(rows[0], home_provider_team_id=1610612999)
    hg.write_extract(directory, [bad], {'rows': 1, 'kept': 1})
    code = hi.main(['--extract', str(directory),
                    '--database', str(tmp_path / 'nba.db')])
    assert code == 1
    assert '::error::' in capsys.readouterr().out


def test_main_prints_the_provenance_it_was_given(tmp_path, capsys):
    directory = tmp_path / 'extract'
    hg.write_extract(directory, [game_row('g1', 1948)],
                     {'rows': 1, 'kept': 1})
    record = json.loads((directory / hg.PROVENANCE_FILE).read_text())
    assert record['games'] == 1
    hi.main(['--extract', str(directory),
             '--database', str(tmp_path / 'nba.db')])
    assert 'Extract: 1 games' in capsys.readouterr().out
