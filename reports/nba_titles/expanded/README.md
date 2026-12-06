# NBA title research after award audit and statistical championships

| Result | Previous historical run | Completed award audit | With scoring and assists championships |
| --- | ---: | ---: | ---: |
| Resolved award rows | 1,357 | 1,403 | 1,403 |
| Complete top-five MVP seasons | 23 | 65 | 65 |
| Sovereign | 20 | 29 | 29 |
| Bastion from awards | 26 | 27 | 27 |
| Consensus | 38 | 38 | 38 |
| Scoring Crown | — | — | 9 |
| Architect | — | — | 13 |
| Players with at least three research norms | 4 | 7 | 14 |

The award audit adds Kobe Bryant, Kevin Garnett and Hakeem Olajuwon to the original four research GM cases. Published MVP voting supports their additional Sovereign norm. The championship pathways bring seven more players to three norms.

| Player | Championship pathways among their qualifying norms |
| --- | --- |
| Bob Cousy | Architect |
| Chris Paul | Architect |
| James Harden | Scoring Crown and Architect |
| Kevin Durant | Scoring Crown |
| Magic Johnson | Architect |
| Oscar Robertson | Architect |
| Wilt Chamberlain | Scoring Crown |

The award corpus resolves all 1,403 rows after the source-backed alias pass. The six historically incomplete MVP ballots remain unresolved for the voting-dependent pathways. The award dataset and roster matching remain research inputs. The counts refer to observed qualification under the evaluated pathways.

The NBA Guide supplies all 80 scoring champions and 80 assists champions from 1946–47 through 2025–26. Its record uses season totals through 1968–69 and per-game figures beginning in 1969–70. These are official title observations, so they require no reconstruction of traded players’ lines. Qualification by other leaderboard placements remains unresolved. That work needs era-specific eligibility and complete season totals, or a validated official ranked source with the requisite depth and ties. The remaining five norms and defensive impact Bastion also remain outside this run.

## Evidence

- [Qualification gains and losses with source references](qualification_changes.csv)
- [Qualified pathways and seasons](norm_recipients.csv)
- [Reviewed award identity matches](reviewed_award_matches.csv)
- [Official statistical championships](statistical_champions.csv)
- [MVP ballot coverage](mvp_ballot_coverage.csv)
- [Expanded summary](gm_backtest.json) and [award-audit-only summary](award_audit_summary.json)

## Reproduce

Use the arguments from the [historical award run](../historical/README.md), with the reviewed identity file and saved Basketball-Reference ballots for seasons ending 1956 through 2026. The summary records each ballot hash. Add the arguments below for the expanded run. Omit the NBA Guide argument to reproduce the award-only stage.

```sh
pdftotext -layout 2026-27-NBA-Guide_v2.pdf nba-guide.txt
# Add these to the historical backtest command.
--reviewed-aliases data/nba/gm/reviewed_aliases.csv --nba-guide nba-guide.txt
```

The [NBA Guide PDF](https://cdn.nba.com/manage/2026/10/2026-27-NBA-Guide_v2.pdf) used here has SHA-256 `924efc17f538362800eead6600ebb12b1986b53f8fee2e595b05489be354ac05`. The scoring and assists tables are on PDF pages 122 and 125. No titles were certified.
