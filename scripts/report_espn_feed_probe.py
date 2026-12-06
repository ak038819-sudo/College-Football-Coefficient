#!/usr/bin/env python3
"""Lay an ESPN feed probe's report out as Markdown.

Separate from the probe itself so that a report can be re-read from a
downloaded artifact without asking ESPN anything again, and so that a
formatting mistake cannot cost a measurement.
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

SECTION_LABELS = [
    ('plays', 'plays'),
    ('plays_with_participants', 'plays naming the players'),
    ('drives', 'drives'),
    ('box_player_rows', 'player box'),
    ('box_team_stat_rows', 'team box'),
    ('win_probability', 'win prob.'),
    ('scoring_plays', 'scoring'),
    ('odds', 'odds'),
    ('officials', 'officials'),
]


def render(report):
    lines = ['', '## ESPN feed probe', '',
             f"Ran at {report['ran_at']}. "
             f"{report['requests']['requests']} requests, "
             f"{report['requests']['bytes'] / 1e6:.1f} MB transferred, "
             f"median {report['requests']['seconds_median']}s, "
             f"slowest {report['requests']['seconds_max']}s.", '',
             f"Statuses: {report['requests']['statuses']}. "
             f"Refused with 429: {report['requests']['rate_limited']}.", '']

    lines += ['| league | summaries | seasons enumerated | plays from | '
              'player box from | win prob. from | players named from | '
              'median summary |',
              '| --- | --- | --- | --- | --- | --- | --- | --- |']
    for row in report['headline'].values():
        size = row['median_summary_bytes']
        lines.append(
            f"| {row['label']} | {row['games_answered']}/{row['games_asked']} "
            f"| {row['seasons_enumerated']}/{row['seasons_asked']} "
            f"| {row['first_season_with_plays'] or '--'} "
            f"| {row['first_season_with_player_box'] or '--'} "
            f"| {row['first_season_with_win_probability'] or '--'} "
            f"| {row['first_season_with_participants'] or '--'} "
            f"| {f'{size / 1024:.0f} KB' if size else '--'} |")

    for league, league_report in report['leagues'].items():
        lines += ['', f"### {league_report['label']}", '',
                  f"Our archive: {league_report['archive']}.", '']
        join = league_report['join']
        lines.append(
            f"**Join.** On the {join['team_key']}, "
            f"{join['team_sides_matched']} of "
            f"{join['team_sides_matched'] + join['team_sides_unmatched']} "
            f"sides seen reached one of the "
            f"{join['teams_in_our_export']} teams we carry.")
        if join['unmatched_examples']:
            lines.append(f"Unmatched: "
                         f"{', '.join(join['unmatched_examples'])}.")
        if join.get('games_checked'):
            if 'games_matched_on_id' in join:
                lines.append(
                    f"Game ids: {join['games_matched_on_id']} of "
                    f"{join['games_checked']} sampled games were already in "
                    f"our export under the same id, "
                    f"{join['games_matched_on_date_and_sides']} more matched "
                    f"on date and sides.")
            else:
                lines.append(f"Game ids: {join['games_matched']} of "
                             f"{join['games_checked']} sampled games matched "
                             f"an id we already store.")
        if join.get('note'):
            lines.append(join['note'])

        burst = league_report['burst']
        if burst.get('ran'):
            lines += ['', f"**Unpaused burst.** {burst['requests']} requests "
                      f"in {burst['seconds']}s "
                      f"({burst['requests_per_second']}/s), statuses "
                      f"{burst['statuses']}, median "
                      f"{burst['seconds_median']}s. First 429 at "
                      f"{burst['first_refusal_at'] or 'none'}."]

        lines += ['', '| season | events | sampled | answered | '
                  + ' | '.join(label for _, label in SECTION_LABELS)
                  + ' | median bytes |',
                  '| --- | --- | --- | --- | '
                  + ' | '.join('---' for _ in SECTION_LABELS) + ' | --- |']
        for row in league_report['coverage']:
            cells = [str(row[key]) if row.get(key) is not None else '--'
                     for key, _ in SECTION_LABELS]
            events = row['events'] if row['enumerated'] else 'not answered'
            lines.append(
                f"| {row['season']} | {events} | {row['sampled']} "
                f"| {row['answered']} | " + ' | '.join(cells)
                + f" | {row['median_bytes'] or '--'} |")

        keys = sorted({key for season_row in league_report['seasons'].values()
                       for row in season_row['summaries']
                       for key in (row.get('play_keys') or [])})
        if keys:
            lines += ['', '**What a play object carries:** `'
                      + '`, `'.join(keys) + '`.']
        participant_keys = sorted({
            key for season_row in league_report['seasons'].values()
            for row in season_row['summaries']
            for key in (row.get('participant_keys') or [])})
        if participant_keys:
            lines += ['', '**What a play names a person with:** `'
                      + '`, `'.join(participant_keys) + '`.']

        boards = [board for board in league_report['scoreboards']]
        if boards:
            lines += ['', '**Scoreboard days asked for:** ' + ', '.join(
                f"{board['day']} "
                + (f"{board['count']} events" if board.get('ok')
                   else f"FAILED {board.get('status') or board.get('error')}")
                for board in boards)]

    failures = [row for row in report['request_log']
                if row.get('error') or (row.get('status') or 200) >= 400]
    lines += ['', f'### Requests that did not succeed: {len(failures)}', '']
    for row in failures[:40]:
        lines.append(f"- `{row.get('status') or row.get('error')}` "
                     f"{row['url']}")
    if len(failures) > 40:
        lines.append(f"- ...and {len(failures) - 40} more, in the artifact.")
    return '\n'.join(lines) + '\n'


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--report', required=True)
    args = parser.parse_args(argv)
    report = json.loads(Path(args.report).read_text())
    sys.stdout.write(render(report))
    return 0


if __name__ == '__main__':
    sys.exit(main())
