"""Does carrying 54 seasons of history forward help the modern ratings?

Adding the historical games does not only add old seasons. A rating is
carried from one season into the next, so every modern rating starts
somewhere different once 1946-47 to 2000-01 precede it. That is a change to
numbers already published, and it needs to be a MEASURED improvement rather
than an assumption that more data must be better.

The measurement replays the same committed model twice over the same
archive — once over every game, once over the modern seasons alone, which
is what is published today — and scores both on the games our own feed
owns. The score is the Brier score of the pregame win probability, lower
being better, which is what `fit_elo` and the publish gate already use.

This is a REPORT. It writes nothing, publishes nothing and changes no
rating.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

# A script run as `python scripts/...` gets its own directory on the path,
# not the repository root, so `src` is not importable without this. The
# workflow runs it that way, and it failed exactly here.
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.nba.build_ratings import load_config
from src.nba.elo import replay
from src.nba.fit_elo import load_games
from src.nba.store import connect

MODERN_FROM = 2002


def brier(rows, *, first=None, last=None) -> tuple[float | None, int]:
    """The Brier score of the pregame expectations, and how many games.

    Only counted games: an unplayed one has no outcome and the replay
    declined it, so including it would be scoring a game nobody played.
    """
    total, count = 0.0, 0
    for row in rows:
        if not row.get('counted'):
            continue
        season = row['season']
        if first is not None and season < first:
            continue
        if last is not None and season > last:
            continue
        total += (row['home_expected'] - row['outcome']) ** 2
        count += 1
    return (total / count if count else None), count


def ratings_at(rows, season):
    """Each club's rating after the last game it played in that season."""
    final = {}
    for row in rows:
        if row['season'] != season:
            continue
        final[row['home_team_key']] = row['home_postgame']
        final[row['away_team_key']] = row['away_postgame']
    return final


def compare(games, config, *, modern_from=MODERN_FROM) -> dict:
    """Replay with and without the history, and score both on the present."""
    modern_games = [game for game in games if game['season'] >= modern_from]
    if not modern_games:
        raise SystemExit('::error::The archive holds no modern season, so '
                         'there is nothing to measure the effect on.')
    historical = [game for game in games if game['season'] < modern_from]

    with_history, _ = replay(games, config)
    without_history, _ = replay(modern_games, config)

    seasons = sorted({game['season'] for game in modern_games})
    per_season = []
    for season in seasons:
        a, count = brier(with_history, first=season, last=season)
        b, _ = brier(without_history, first=season, last=season)
        per_season.append({'season': season, 'games': count,
                           'with_history': a, 'without_history': b,
                           'better': (None if a is None or b is None
                                      else 'with' if a < b else
                                      'without' if b < a else 'level')})

    overall_with, counted = brier(with_history, first=modern_from)
    overall_without, _ = brier(without_history, first=modern_from)

    # How far the published numbers would move, at the join and at the end.
    moved = {}
    for season in (seasons[0], seasons[-1]):
        a = ratings_at(with_history, season)
        b = ratings_at(without_history, season)
        shared = sorted(set(a) & set(b))
        if not shared:
            continue
        differences = [abs(a[key] - b[key]) for key in shared]
        moved[season] = {
            'clubs': len(shared),
            'mean_absolute_change': sum(differences) / len(differences),
            'largest_change': max(differences),
        }

    return {
        'historical_games': len(historical),
        'modern_games': len(modern_games),
        'modern_seasons': [seasons[0], seasons[-1]],
        'scored_games': counted,
        'brier_with_history': overall_with,
        'brier_without_history': overall_without,
        'improvement': (None if overall_with is None or overall_without is None
                        else overall_without - overall_with),
        'seasons_better_with_history': sum(
            1 for row in per_season if row['better'] == 'with'),
        'seasons_better_without_history': sum(
            1 for row in per_season if row['better'] == 'without'),
        'per_season': per_season,
        'ratings_moved': moved,
    }


def render(summary: dict) -> str:
    def show(value):
        return '—' if value is None else f'{value:.5f}'

    improvement = summary['improvement']
    verdict = ('no measurable difference' if improvement is None
               else 'history HELPS' if improvement > 0
               else 'history HURTS' if improvement < 0 else 'level')
    lines = [
        '### What 54 seasons of history do to the modern ratings',
        '',
        f"Replayed the committed model over {summary['historical_games']:,} "
        f"historical and {summary['modern_games']:,} modern games, and "
        f"scored both on the {summary['scored_games']:,} games our own feed "
        f"owns ({summary['modern_seasons'][0]}-"
        f"{summary['modern_seasons'][1]}).",
        '',
        '| replay | Brier on the modern seasons |',
        '| --- | --- |',
        f"| with the history | {show(summary['brier_with_history'])} |",
        f"| without it, as published today | "
        f"{show(summary['brier_without_history'])} |",
        '',
        f'**{verdict}**'
        + ('' if improvement is None
           else f', by {abs(improvement):.5f} of Brier. '
                f"{summary['seasons_better_with_history']} seasons score "
                f"better with the history and "
                f"{summary['seasons_better_without_history']} without it."),
        '',
    ]
    if summary['ratings_moved']:
        lines += ['How far the published numbers move:', '',
                  '| end of season | clubs | mean change | largest |',
                  '| --- | --- | --- | --- |']
        for season, moved in sorted(summary['ratings_moved'].items()):
            lines.append(
                f"| {season} | {moved['clubs']} | "
                f"{moved['mean_absolute_change']:.1f} Elo | "
                f"{moved['largest_change']:.1f} Elo |")
        lines.append('')
    lines += ['| season | games | with history | without | better |',
              '| --- | --- | --- | --- | --- |']
    for row in summary['per_season']:
        lines.append(
            f"| {row['season']} | {row['games']} | "
            f"{show(row['with_history'])} | "
            f"{show(row['without_history'])} | {row['better']} |")
    return '\n'.join(lines) + '\n'


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--database', default=None)
    parser.add_argument('--config', default=None)
    parser.add_argument('--modern-from', type=int, default=MODERN_FROM)
    parser.add_argument('--json', default=None,
                        help='Also write the summary here.')
    args = parser.parse_args(argv)

    connection = connect(args.database)
    try:
        games = load_games(connection)
    finally:
        connection.close()
    if not games:
        print('::error::The archive holds no rateable game.')
        return 1

    summary = compare(games, load_config(args.config)['elo'],
                      modern_from=args.modern_from)
    print(render(summary))
    if args.json:
        Path(args.json).write_text(json.dumps(summary, indent=2) + '\n')
    return 0


if __name__ == '__main__':
    sys.exit(main())
