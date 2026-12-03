"""The history-effect measurement: it must be able to say history hurts."""
import pytest
from scripts import measure_nba_history_effect as measure

CONFIG = {'k': 20, 'home_advantage': 80, 'offseason_retention': 0.6,
          'margin_model': 'result_only', 'reference_margin': 11.0}


def game(key, season, home, away, home_points, away_points, date):
    return {'game_key': key, 'season': season, 'season_type': 'regular',
            'game_date': date, 'tipoff_utc': None, 'neutral_site': 0,
            'home_team_key': home, 'away_team_key': away,
            'home_points': home_points, 'away_points': away_points}


def archive():
    rows = []
    # 1950: A beats B every time, so A carries a high rating into 2002.
    for index in range(20):
        rows.append(game(f'h{index}', 1950, 'A', 'B', 110, 100,
                         f'1950-01-{index % 28 + 1:02d}'))
    # 2002: A keeps beating B, which a replay that knows 1950 expects.
    for index in range(20):
        rows.append(game(f'm{index}', 2002, 'A', 'B', 110, 100,
                         f'2002-01-{index % 28 + 1:02d}'))
    return rows


def test_it_scores_both_replays_on_the_modern_games_only():
    summary = measure.compare(archive(), CONFIG)
    assert summary['historical_games'] == 20
    assert summary['modern_games'] == 20
    assert summary['scored_games'] == 20
    assert summary['modern_seasons'] == [2002, 2002]


def test_history_helps_when_the_old_form_continues():
    summary = measure.compare(archive(), CONFIG)
    assert summary['brier_with_history'] < summary['brier_without_history']
    assert summary['improvement'] > 0
    assert 'HELPS' in measure.render(summary)


def test_history_hurts_when_the_old_form_reverses():
    """The measurement has to be able to come out the other way, or it is
    not a measurement."""
    rows = archive()
    for row in rows:
        if row['season'] == 2002:
            row['home_points'], row['away_points'] = 100, 110
    summary = measure.compare(rows, CONFIG)
    assert summary['brier_with_history'] > summary['brier_without_history']
    assert summary['improvement'] < 0
    assert 'HURTS' in measure.render(summary)


def test_it_reports_how_far_the_published_numbers_move():
    summary = measure.compare(archive(), CONFIG)
    moved = summary['ratings_moved'][2002]
    assert moved['clubs'] == 2
    assert moved['mean_absolute_change'] > 0
    assert moved['largest_change'] >= moved['mean_absolute_change']


def test_an_unplayed_game_is_not_scored():
    rows = archive()
    rows.append(game('m99', 2002, 'A', 'B', None, None, '2002-02-01'))
    summary = measure.compare(rows, CONFIG)
    assert summary['scored_games'] == 20


def test_brier_is_none_when_nothing_is_counted():
    value, count = measure.brier([])
    assert (value, count) == (None, 0)


def test_an_archive_with_no_modern_season_is_refused():
    rows = [row for row in archive() if row['season'] < 2002]
    with pytest.raises(SystemExit):
        measure.compare(rows, CONFIG)


def test_the_report_names_every_modern_season():
    rows = archive()
    for index in range(20):
        rows.append(game(f'n{index}', 2003, 'A', 'B', 110, 100,
                         f'2003-01-{index % 28 + 1:02d}'))
    text = measure.render(measure.compare(rows, CONFIG))
    assert '| 2002 |' in text
    assert '| 2003 |' in text
