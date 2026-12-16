"""The guard on re-fetching a committed per-game advanced season.

2001-2025 were fetched before CFBD carried the rushing/passing splits, so
widening them replaces each file whole. The failure worth refusing is the one
nothing downstream could detect: a provider answering an old season with fewer
games than it did before, deleting real measurements on the way in.
"""
from __future__ import annotations

import csv
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'src'))

import check_game_advanced_refetch as guard  # noqa: E402

OLD_COLUMNS = ['season_year', 'game_id', 'week', 'team', 'opponent',
               'garbage_time_excluded', 'off_plays', 'off_ppa',
               'off_success_rate', 'off_explosiveness']
NEW_COLUMNS = OLD_COLUMNS + ['off_rush_success_rate', 'off_rush_ppa',
                             'off_rush_explosiveness', 'off_pass_success_rate',
                             'off_pass_ppa', 'off_pass_explosiveness']


def write(path, columns, rows):
    with path.open('w', newline='', encoding='utf-8') as handle:
        writer = csv.DictWriter(handle, fieldnames=columns)
        writer.writeheader()
        for row in rows:
            writer.writerow(row)
    return path


def row(game_id='1', team='Alabama', **over):
    base = {'season_year': 2003, 'game_id': game_id, 'week': 1, 'team': team,
            'opponent': 'Auburn', 'garbage_time_excluded': 1, 'off_plays': 70,
            'off_ppa': 0.21, 'off_success_rate': 0.44, 'off_explosiveness': 1.3}
    base.update(over)
    return base


def files(tmp_path, old_rows, new_rows):
    return (write(tmp_path / 'old.csv', OLD_COLUMNS, old_rows),
            write(tmp_path / 'new.csv', NEW_COLUMNS, new_rows))


def split(**over):
    base = dict(off_rush_success_rate=0.5, off_rush_ppa=0.2,
                off_rush_explosiveness=1.1, off_pass_success_rate=0.4,
                off_pass_ppa=0.3, off_pass_explosiveness=1.8)
    base.update(over)
    return base


def test_a_refetch_that_only_adds_splits_passes(tmp_path):
    old, new = files(tmp_path, [row()], [dict(row(), **split())])
    assert guard.main([str(old), str(new)]) == 0


def test_a_team_game_the_refetch_would_delete_refuses_the_season(tmp_path):
    """The one failure nothing downstream could detect: Elo would simply take
    its fallback path for the games that vanished."""
    old, new = files(tmp_path, [row(game_id='1'), row(game_id='2')],
                     [dict(row(game_id='1'), **split())])
    assert guard.main([str(old), str(new)]) == 1


def test_a_loss_is_counted_by_team_and_not_only_by_game(tmp_path):
    """One side of a game going missing is half a game lost, and a check that
    compared game ids alone would call it unchanged."""
    old, new = files(tmp_path, [row(team='Alabama'), row(team='Auburn')],
                     [dict(row(team='Alabama'), **split())])
    result = guard.compare(guard.read_rows(old), guard.read_rows(new))
    assert result['lost'] == [('1', 'Auburn')]
    assert guard.main([str(old), str(new)]) == 1


def test_new_team_games_are_what_the_refetch_is_for(tmp_path):
    old, new = files(tmp_path, [row(game_id='1')],
                     [dict(row(game_id='1'), **split()),
                      dict(row(game_id='9'), **split())])
    result = guard.compare(guard.read_rows(old), guard.read_rows(new))
    assert result['gained'] == [('9', 'Alabama')] and not result['lost']
    assert guard.main([str(old), str(new)]) == 0


def test_a_recomputed_headline_value_is_reported_and_kept(tmp_path):
    """The provider does recompute. A number moving is worth printing, not a
    reason to keep the older copy."""
    old, new = files(tmp_path, [row(off_ppa=0.21)],
                     [dict(row(off_ppa=0.33), **split())])
    result = guard.compare(guard.read_rows(old), guard.read_rows(new))
    assert [c[1] for c in result['changed']] == ['off_ppa']
    assert guard.main([str(old), str(new)]) == 0


def test_an_unchanged_value_spelled_differently_is_not_a_change(tmp_path):
    """'0.44' and '0.4400' are the same measurement."""
    old, new = files(tmp_path, [row(off_success_rate='0.44')],
                     [dict(row(off_success_rate='0.440000'), **split())])
    assert guard.compare(guard.read_rows(old), guard.read_rows(new))['changed'] == []


def test_a_response_with_no_splits_at_all_is_reported(tmp_path):
    """CFBD's play-type splits may simply not exist for an old season. That is
    a fact about coverage, and the run must say so rather than look successful
    and change nothing."""
    old, new = files(tmp_path, [row()], [row()])
    result = guard.compare(guard.read_rows(old), guard.read_rows(new))
    assert result['team_games_with_splits'] == 0
    assert 'no rushing/passing splits reported' in guard.report(result)


def test_a_season_with_nothing_committed_yet_is_all_gain(tmp_path):
    old = tmp_path / 'missing.csv'
    new = write(tmp_path / 'new.csv', NEW_COLUMNS, [dict(row(), **split())])
    assert guard.main([str(old), str(new)]) == 0


def test_the_report_names_the_season_and_the_counts(tmp_path):
    old, new = files(tmp_path, [row()], [dict(row(), **split())])
    text = guard.report(guard.compare(guard.read_rows(old), guard.read_rows(new)), '2003')
    assert text.startswith('2003:')
    assert '1 team-games committed' in text and '1 team-games report one' in text


def test_a_row_naming_no_team_is_not_comparable_and_not_a_loss(tmp_path):
    """A nameless row cannot be matched to anything, and treating it as lost
    would block the season's re-fetch for good."""
    old, new = files(tmp_path, [row(), row(team='')],
                     [dict(row(), **split())])
    result = guard.compare(guard.read_rows(old), guard.read_rows(new))
    assert result['old'] == 1 and result['lost'] == []
    assert guard.main([str(old), str(new)]) == 0
