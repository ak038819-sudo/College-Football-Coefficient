# NBA Grand Master impact pilot

This pilot tests regular-season Ascendancy, Standard, defensive-impact Bastion, Complete Player and a postseason Conqueror variant using measured ESPN Net Points. The [17-player historical research field](../leaderboards/README.md) remains the current combined result. The baseline pilot added no positive impact pathways and issued no certifications.

| Result | Observed outcome |
| --- | --- |
| Measured seasons audited | 2018–19 through 2025–26 |
| Regular seasons usable for rankings | 2018–19 through 2022–23 |
| Eligible player-seasons ranked | 715 |
| Complete Conqueror player-team runs | 566 |
| Conqueror passes | 0 |
| Rejected recent seasons | 2023–24 and 2024–25 have team-minute discrepancies. 2025–26 is missing grades for two regular-season games. |

Under the baseline, James Harden ranked first in 2018–19 and 2019–20, Joel Embiid ranked first in 2020–21, and Nikola Jokić ranked first in 2021–22 and 2022–23. Requiring 75% participation and 28 average minutes excludes Embiid’s 51 games in the 72-game 2020–21 season. Jokić then ranks first in three observed seasons. The outcome is sensitive to the cohort definition, so the historical research tally uses the baseline only. Standard’s seven-season pathways and defensive-impact Bastion’s six-season pathway require more covered seasons than this pilot provides.

For Conqueror, the strongest baseline observed run was Jokić in 2018–19 with seven elite games in 14 team games. Lowering the elite threshold from the 90th to the 85th percentile or the minimum run length from 10 to eight produced zero passes in the usable seasons. The 86.5% sporting threshold was held fixed.

## Methods and limits

- A player must appear in at least 70% of scheduled regular-season games and average 24 minutes. For traded players this pilot uses the maximum scheduled games of their appearance teams. The pilot tests 65% and 20 minutes, and 75% and 28 minutes, as sensitivity checks.
- Season offense and defense divide cumulative side-specific Net Points by cumulative corresponding on-court team possessions. Overall is their sum. The pilot resets each season and uses exact competition ranks.
- A team’s minutes must reconcile to five player-spots for regulation and whole overtime periods, within 30 aggregate seconds. Ten games with blank schedule team IDs used the grade feed’s unanimous home and away assignments. The audit records each. A short appearance of at most 60 seconds with no usable grade still counts toward participation and minutes. Its grade is omitted from the Net Points sum. Any unusable longer appearance or missing team minutes leaves the season unresolved.
- Conqueror uses the nearest-rank 90th percentile of regular-season single-game ratings for appearances of at least 24 minutes. The same minimum applies to an elite playoff game in this pilot. The denominator includes each team playoff game, including the player’s absences. A failed coverage check makes the affected run unresolved. Play-in and NBA Cup finals are excluded.
- ESPN’s measured Net Points begin in 2018–19 in this archive. The existing model for earlier years estimates grades from box scores and plus-minus. Its validation evaluates season-end Player Elo agreement. It does not yet establish rank, component or playoff threshold stability for this season-reset pilot. EAN remains separate research on PR #215.

## Reproduce

Save the [source Parquet assets](https://github.com/llimllib/nba_data/blob/main/docs/DATA_DICTIONARY.md) using the URLs and SHA-256 hashes in [the summary](impact_summary.json). Use names such as `2019-games.parquet` and `2019-grades.parquet`. Generate the identity crosswalk using the [historical leaderboard backtest](../leaderboards/README.md).

```sh
python -m scripts.backtest_nba_gm_impact \
  --source /path/to/snapshots --output /path/to/impact-results \
  --crosswalk /path/to/nba_player_crosswalk.csv \
  --baseline reports/nba_titles/leaderboards/norm_recipients.csv
```

The runner writes per-season ranks and per-player playoff runs for independent review. The committed [game audit](game_audit.csv), [season coverage](season_coverage.csv) and [sensitivity results](sensitivity.csv) identify which evidence was usable.
