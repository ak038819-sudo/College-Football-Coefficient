# NBA statistical leaderboard backtest

The official NBA Guide season reviews supplied fully verified top-five scoring results for **77 of 80 seasons** and top-three assists results for **69 of 80 seasons**. The runner resolved all 592 accepted leaderboard rows to research player identities.

| Result | Championship-only baseline | With leaderboard placements |
| --- | ---: | ---: |
| Scoring Crown | 9 | 15 |
| Architect | 13 | 13 |
| Players with at least three research norms | 14 | 17 |

**Bob Pettit, Karl Malone and Shaquille O’Neal** crossed the three-norm threshold. Kobe Bryant, LeBron James and Kareem Abdul-Jabbar also gained Scoring Crown and already had three award norms. Some existing recipients established an earlier qualifying season or an additional pathway with the new evidence.

## Rank and coverage checks

The runner reads the published regular-season leaderboards, which carry the season’s statistical eligibility, and anchors each column to the separately published champion. It ranks official season totals through 1968–69 and compares exact totals divided by games from 1969–70 onward. For traded players it uses the Guide’s single season line. Exact ties extend the cutoff and get the same competition rank. Rounded averages are used only in checking the source presentation.

A leaderboard needs a traceable champion, ordered scores and a lower score beyond the cutoff. The runner quarantines missing, inconsistent or ambiguous tables. This leaves three scoring seasons and eleven assists seasons unresolved for non-title places. Known titles still count as rank-one finishes in those seasons. The six documented ballot gaps and still-unimplemented impact norms mean 17 is a research count under current evidence. No titles were certified.

- [Leaderboard coverage and PDF page numbers](statistical_leaderboard_coverage.csv)
- [Qualification changes and evidence references](qualification_changes.csv)
- [Current norm recipients](norm_recipients.csv)
- [Backtest summary](gm_backtest.json)

Replay the [prior input recipe](../expanded/README.md) with the current code and reviewed identities. The runner generates the full accepted rows as `statistical_leaderboards.csv` in the output directory and stores the linked evidence in SQLite.
