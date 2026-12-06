"""Measure what estimating the postseason would do. Store nothing.

The archive holds NOT ONE estimated playoff grade.
`src/nba/player_impact.py` reads regular-season appearances only, so a
career rated from 2018-19 has its postseason counted as evidence and one
rated 2001-02 to 2017-18 does not, and Conqueror -- what share of a
playoff run a man was elite in -- cannot be calibrated before 2018-19 by
any change to the pilot.

Austin's ruling on 2026-12-06 was MEASURE IT FIRST, CHANGE NOTHING. So
this script opens the archive read-only, estimates the postseason in
memory, and answers three questions with numbers:

1. IS THE ESTIMATE ANY GOOD THERE? The models were fitted on regular
   games. 2018-19 onward measures the postseason, so the estimate can be
   checked against the grades it is trying to reproduce, and against the
   same model's accuracy on the same seasons' regular games as a control.
   If the postseason is harder, this is where it shows.
2. HOW MUCH EVIDENCE WOULD IT ADD? Appearances, games and people per
   season over 2001-02 to 2017-18.
3. HOW FAR WOULD PUBLISHED RATINGS MOVE? Two whole replays, one as
   published and one with the estimated playoff grades folded in, and the
   distance between the ratings they end on.

Nothing here writes. The database is opened read-only and no row of any
table is inserted, updated or deleted.
"""

import argparse
import csv
import json
import sqlite3
from collections import defaultdict
from pathlib import Path

from src.nba import net_points, player_elo, player_impact, season_impact
from src.nba.fit_player_impact import correlation, rates

# `game.season_type` for a playoff game. The play-in is its own stage and
# is NOT the postseason: a club can lose one and have no playoff run.
POSTSEASON = 'postseason'

MEASURED_SQL = (
    'SELECT n.person_key, n.game_key, n.offense_net_points, '
    '       n.defense_net_points, n.offense_team_possessions, '
    '       n.defense_team_possessions '
    'FROM player_net_points n JOIN game g ON g.game_key = n.game_key '
    'WHERE n.season = ? AND n.evidence = ? AND g.season_type = ? '
    '  AND n.played = 1 AND n.offense_team_possessions > 0 '
    '  AND n.defense_team_possessions > 0')

DATES_SQL = ('SELECT game_key, game_date, tipoff_utc FROM game '
             'WHERE season = ? AND season_type = ?')


def open_read_only(path):
    """Read-only, and the URI flag is what makes it so, not a convention."""
    connection = sqlite3.connect(f'file:{Path(path)}?mode=ro', uri=True)
    connection.row_factory = sqlite3.Row
    return connection


def measured_postseason(connection, season):
    rows = connection.execute(MEASURED_SQL, (int(season),
                                             player_impact.MEASURED,
                                             POSTSEASON))
    return [dict(row) for row in rows]


def paired(estimated, measured):
    """The appearances both hold, as ((off, def) estimated, measured)."""
    index = {(row['person_key'], row['game_key']): row for row in measured}
    pairs = []
    for row in estimated:
        found = index.get((row['person_key'], row['game_key']))
        if found is not None:
            pairs.append((rates(row), rates(found)))
    return pairs


def _rmse(pairs, side):
    if not pairs:
        return None
    total = sum((guess[side] - truth[side]) ** 2 for guess, truth in pairs)
    return (total / len(pairs)) ** 0.5


def accuracy(pairs):
    """Per-side correlation and RMSE on the per-100 grade."""
    out = dict(appearances=len(pairs))
    for side, name in ((0, 'offense'), (1, 'defense')):
        guesses = [guess[side] for guess, _ in pairs]
        truths = [truth[side] for _, truth in pairs]
        value = correlation(guesses, truths)
        out[f'{name}_correlation'] = (None if value is None
                                      else round(value, 6))
        error = _rmse(pairs, side)
        out[f'{name}_rmse_per_100'] = None if error is None else round(error, 6)
    return out


def our_people(connection, season):
    """ESPN's player id -> our person, as the import itself resolved it.

    Not a second crosswalk. The stored regular-season rows already carry
    both ids, so this reuses the import's own decisions rather than
    re-deciding them for the playoffs.
    """
    rows = connection.execute(
        'SELECT DISTINCT source_player_id, person_key, resolved_by '
        'FROM player_net_points WHERE season = ? AND evidence = ?',
        (int(season), player_impact.MEASURED))
    return {row['source_player_id']: (row['person_key'], row['resolved_by'])
            for row in rows if row['source_player_id']}


def espn_playoff_grades(connection, season, games, grades):
    """ESPN's own playoff grades, on our ids.

    THE ONLY MEASURED PLAYOFF GRADES ANYWHERE REACHABLE. The import keeps
    the regular season alone -- `crosswalk_games` drops every other stage
    -- so `player_net_points` holds no playoff grade in any season, and
    the archive is where an estimate of the postseason has to be checked.
    """
    by_side, by_pair = net_points.archive_games(connection, season)
    resolved, unresolved = net_points.crosswalk_games(
        games, grades, by_side, by_pair, stage=net_points.PLAYOFFS)
    rows, dropped = net_points.rows_for(season, grades, resolved,
                                        our_people(connection, season))
    kept = [row for row in rows if net_points.gradeable(row)]
    return kept, dict(dropped, unresolved_games=len(unresolved),
                      ungradeable=len(rows) - len(kept))


def read_archive(season, root=None):
    """The two archive files for a season, read off disk or fetched."""
    out = []
    for dataset in ('games', 'grades'):
        path, _ = net_points.load_asset(dataset, season, root=root,
                                        reuse_cache=True)
        out.append(net_points.read(path))
    return out


def validation(connection, config, seasons, *, archive=None, root=None):
    """Check the estimate against the grades it is trying to reproduce.

    The postseason is the question; the same seasons' regular games are
    the control, so a postseason that is harder shows as a difference
    rather than as a number with nothing to compare it to. Both models
    are reported for both stages, because 2001-02 to 2008-09 carries no
    `plus_minus` and can only ever use the box-only one.
    """
    reader = archive if archive is not None else read_archive
    out = []
    for season in seasons:
        try:
            games, grades = reader(season, root)
        except Exception as problem:            # noqa: BLE001 - reported
            out.append(dict(season=int(season), stage='postseason',
                            model=None, appearances=0,
                            offense_correlation=None,
                            offense_rmse_per_100=None,
                            defense_correlation=None,
                            defense_rmse_per_100=None,
                            note=f'archive unreadable: {problem}'))
            continue
        playoffs, notes = espn_playoff_grades(connection, season, games,
                                              grades)
        truth = {'postseason': playoffs,
                 'regular_season': measured_regular(connection, season)}
        for stage, label in ((player_impact.POSTSEASON, 'postseason'),
                             (player_impact.REGULAR, 'regular_season')):
            for evidence in (player_impact.ESTIMATED_WITH_PLUS_MINUS,
                             player_impact.ESTIMATED_FROM_BOX):
                guess, _ = player_impact.estimate_season(
                    connection, season, config, season_type=stage,
                    evidence=evidence)
                row = accuracy(paired(guess, truth[label]))
                if not row['appearances']:
                    continue
                out.append(dict(season=int(season), stage=label,
                                model=evidence, **row,
                                note='' if label == 'regular_season'
                                else json.dumps(notes, sort_keys=True)))
    return out


def measured_regular(connection, season):
    """The control: the same seasons' regular games, measured."""
    rows = connection.execute(MEASURED_SQL, (int(season),
                                             player_impact.MEASURED,
                                             player_impact.REGULAR))
    return [dict(row) for row in rows]


def coverage(connection, config, seasons):
    """What estimating the postseason would add, season by season."""
    out, rows_by_season = [], {}
    for season in seasons:
        rows, evidence = player_impact.estimate_season(
            connection, season, config, season_type=player_impact.POSTSEASON)
        if evidence is None:
            continue
        rows_by_season[int(season)] = rows
        stored = len(measured_postseason(connection, season))
        out.append(dict(
            season=int(season), evidence=evidence,
            estimated_appearances=len(rows),
            estimated_games=len({row['game_key'] for row in rows}),
            estimated_people=len({row['person_key'] for row in rows}),
            grades_already_stored=stored))
    return out, rows_by_season


def dated(connection, season, rows):
    """Put each estimated row in the replay's order: date, tip-off, game."""
    index = {row['game_key']: (row['game_date'], row['tipoff_utc'] or '')
             for row in connection.execute(DATES_SQL, (int(season),
                                                       POSTSEASON))}
    out = []
    for row in rows:
        when = index.get(row['game_key'])
        if when is None:
            # No scheduled playoff game for this grade: it cannot be
            # placed in the walk, so it is not counted in one.
            continue
        out.append(dict(row, game_date=when[0], tipoff_utc=when[1] or None))
    return out


def order(row):
    return (row.get('game_date') or '', row.get('tipoff_utc') or '',
            row['game_key'], row['person_key'])


def walk(connection, settings, extra=None):
    """The published replay, read-only, with rows optionally folded in.

    This mirrors `player_elo.build` without its snapshot, its model row or
    its writes. `extra` maps a season to further appearance rows.
    """
    first = int(settings['first_season'])
    impacts = defaultdict(player_elo.Impact)
    ending = {}
    for season in player_elo.seasons_present(connection, first):
        stored = net_points.season_rows(connection, season)
        coarse = season_impact.season_rows(connection, season)
        if stored and coarse:
            raise ValueError(f'Season {season} carries both layers')
        if coarse:
            made, impacts = player_elo.replay_seasons(
                coarse, half_life=settings['half_life_possessions'],
                impacts=impacts)
        else:
            rows = stored + list((extra or {}).get(int(season), ()))
            rows.sort(key=order)
            made, impacts = player_elo.replay(
                rows, half_life=settings['half_life_possessions'],
                impacts=impacts)
        for record in made:
            ending[record['person_key']] = record['postgame_impact']
    return ending


def movement(published, widened, names, *, scale, biggest=25):
    """How far each career's rating moves, and who moves most."""
    moved, rows = [], []
    for person, before in sorted(published.items()):
        after = widened.get(person)
        if before is None or after is None:
            continue
        shift = abs(float(scale) * (after - before))
        moved.append(shift)
        rows.append(dict(person_key=person, player=names.get(person, ''),
                         published_elo=round(player_elo.elo(before, scale), 3),
                         widened_elo=round(player_elo.elo(after, scale), 3),
                         elo_change=round(float(scale) * (after - before), 3),
                         absolute_elo_change=round(shift, 3)))
    moved.sort()
    rows.sort(key=lambda row: (-row['absolute_elo_change'], row['person_key']))
    return rows[:biggest], dict(
        careers_compared=len(moved),
        careers_unmoved=sum(1 for one in moved if one < 0.05),
        median_absolute_elo_change=round(_median(moved), 3) if moved else None,
        p90_absolute_elo_change=(round(moved[int(0.9 * (len(moved) - 1))], 3)
                                 if moved else None),
        largest_absolute_elo_change=round(moved[-1], 3) if moved else None)


def _median(ordered):
    middle = len(ordered) // 2
    if len(ordered) % 2:
        return ordered[middle]
    return (ordered[middle - 1] + ordered[middle]) / 2.0


def player_names(connection):
    return {row['person_key']: (row['display_name'] or row['full_name'])
            for row in connection.execute(
                'SELECT person_key, full_name, display_name FROM person')}


def write_csv(path, rows):
    if not rows:
        path.write_text('', encoding='utf-8')
        return
    with path.open('w', encoding='utf-8', newline='') as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--db', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--biggest-movers', type=int, default=25)
    args = parser.parse_args(argv)

    connection = open_read_only(args.db)
    config = player_impact.load()
    settings = player_elo.model_config()
    first_measured = int(config.get('first_measured_season', 2019))
    seasons = [int(one[0]) for one in connection.execute(
        'SELECT DISTINCT season FROM person_game WHERE season >= ? '
        'ORDER BY season', (player_impact.FIRST_SEASON,))]

    checks = validation(connection, config,
                        [one for one in seasons if one >= first_measured])
    rows, by_season = coverage(connection, config,
                               [one for one in seasons if one < first_measured])
    extra = {season: dated(connection, season, found)
             for season, found in by_season.items()}

    published = walk(connection, settings)
    widened = walk(connection, settings, extra=extra)
    movers, shift = movement(published, widened, player_names(connection),
                             scale=settings['display_scale'],
                             biggest=args.biggest_movers)

    args.output.mkdir(parents=True, exist_ok=True)
    write_csv(args.output / 'validation.csv', checks)
    write_csv(args.output / 'coverage.csv', rows)
    write_csv(args.output / 'biggest_movers.csv', movers)
    summary = dict(
        stored_nothing=True,
        measured_seasons=[one for one in seasons if one >= first_measured],
        estimated_seasons=[row['season'] for row in rows],
        appearances_added=sum(row['estimated_appearances'] for row in rows),
        games_added=sum(row['estimated_games'] for row in rows),
        people_touched=len({row['person_key'] for row in movers}),
        # THE GAP ITSELF. The import keeps the regular season alone, so
        # this is zero for every season, measured and estimated alike --
        # nobody's postseason counts, in any era.
        playoff_grades_stored_anywhere=sum(
            len(measured_postseason(connection, one)) for one in seasons),
        **shift)
    (args.output / 'summary.json').write_text(
        json.dumps(summary, indent=2, sort_keys=True) + '\n', encoding='utf-8')
    print(json.dumps(summary, indent=2, sort_keys=True))
    print('\nvalidation.csv')
    for row in checks:
        print(json.dumps(row, sort_keys=True))
    print('\ncoverage.csv')
    for row in rows:
        print(json.dumps(row, sort_keys=True))
    print('\nbiggest_movers.csv')
    for row in movers:
        print(json.dumps(row, sort_keys=True))
    return summary


if __name__ == '__main__':
    main()
