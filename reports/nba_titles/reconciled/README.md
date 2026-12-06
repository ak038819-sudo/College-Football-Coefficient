# Season impact reconciliation

ESPN’s published Net Points season totals and official NBA player game logs supply full eligible cohorts for the three regular seasons previously blocked by incomplete game grades. The expanded pilot covers 1,131 player-seasons across 2018–19 through 2025–26.

| Recovered season | Eligible players | Unmatched eligible game counts |
| --- | ---: | ---: |
| 2023–24 | 147 | 0 |
| 2024–25 | 144 | 0 |
| 2025–26 | 125 | 0 |

The runner builds participation and average minutes from the official NBA game logs. It checks each eligible player's game count against the published ESPN season total and checks the game logs against both scheduled teams. It then ranks the Net Points rates using the same side-specific denominators as the game-based pilot. The archive reports that published totals can differ from the saved game grades, particularly in 2025–26. The NBA logs supply eligibility even when ESPN reports slightly different minutes. In the 2022–23 control season, the season-total and game-grade methods agreed on membership at all six tested rank cutoffs under all three eligibility settings.

## Baseline research implications

| Player | Observed impact result | Combined research norms |
| --- | --- | ---: |
| Nikola Jokić | Ascendancy and Standard | 4 |
| Giannis Antetokounmpo | Standard | 3 |
| Rudy Gobert | Defensive-impact Bastion, which he previously satisfied through awards | 1 |

Jokić ranked first in 2021–22, 2022–23 and 2023–24. He also finished top three in five consecutive seasons ending in 2024–25. Jokić and Antetokounmpo each reached seven top-ten seasons by 2024–25. Combining these outcomes with the previous [17-player research field](../leaderboards/README.md) gives **19 provisional cases**. At the looser sensitivity setting, Antetokounmpo fell short of seven top-ten seasons. The roster of impact qualifiers remains exploratory and subject to model validation and certification review.

## The 12 affected games

- **2023–24:** Eight games each lack a single positive-minute NBA appearance in the ESPN game grades.
- **2024–25:** Both games include their NBA player IDs. Four player minutes entries disagree with the NBA logs by more than three seconds.
- **2025–26:** No ESPN player grade rows were available for two games. The NBA logs record 43 positive-minute appearances across them.

These issues still block the baseline regular-season game-grade thresholds for Conqueror in the three recovered seasons. Its 566 evaluated playoff runs remain from the first five seasons. Season totals cannot recover individual game grades.

## Evidence and reproduction

- [Coverage by season](season_coverage.csv)
- [Game-grade differences](game_grade_differences.csv)
- [Season-total reconciliation and control](season_totals_audit.csv) and [control comparison](season_totals_control.csv)
- [Positive pathways and sensitivity settings](positive_pathways.csv)
- [Input URLs, hashes and results](impact_summary.json)

Run the [impact pilot](../impact/README.md) with `--reconciliation /path/to/additional-snapshots`. Save the NBA player game logs and ESPN season totals listed in the summary as `<year>-nba-logs.parquet` and `<year>-totals.parquet`. The control uses the season ending in 2023. The additional snapshots for 2024 through 2026 support the recovered rankings. The runner writes the ranked player-season rows in its output folder.

Source definitions and revision history are in the [NBA archive data dictionary](https://github.com/llimllib/nba_data/blob/main/docs/DATA_DICTIONARY.md).
