# Historical awards and MVP ballots

This run extends the [archive-only baseline](../gm_backtest.md) with NBA roster IDs, official award lists through 2025–26, and available historical MVP voting results. The identity expansion is research-only. It does not alter ESPN or NBA player profiles or certify any title.

| Metric | Archive-only baseline | Historical run |
| --- | ---: | ---: |
| Research player keys | 2,642 | 5,240 |
| Award rows resolved | 788 | 1,357 |
| Award rows unresolved | 615 | 46 |
| Sovereign | 9 | 20 |
| Bastion from awards | 18 | 26 |
| Consensus | 20 | 38 |
| Three award norms | 3 | 4 |

Kareem Abdul-Jabbar joins Michael Jordan, LeBron James and Tim Duncan with three observed award norms. These counts cover the three award norms only. The other seven norms and the defensive impact route to Bastion remain outside the run.

The roster crosswalk matched 2,511 unique normalized names to existing archive keys and added 2,598 NBA roster IDs to the research population. It quarantined 89 ambiguous roster entries. The 5,240 rows represent research keys. Name variants and incomplete career records still prevent treating this as a verified count of distinct players. Official source labels that differ from the roster, such as Ron Artest and Tiny Archibald, remain unresolved without a verified alias.

NBA.com and HoopsHype agree on all 71 MVP winners and 354 of 371 award-season slots under normalized name comparison. The other slots are listed in the audit and include name variants as well as potential differences in selections. NBA.com supplies the evidence in this run.

Of 71 MVP seasons, 23 have complete and identity-resolved top-five results, two have partial identity coverage, six are documented as incomplete, and 40 lack a saved ballot. A ballot needs rank coverage through fifth place and an official winner match. Ties retain the published competition ranks. Partial-identity ballots can establish positively matched finishes while absence remains unknown.

- [Research norm recipients](norm_recipients.csv)
- [Unresolved identity evidence](unresolved_award_identities.csv)
- [Official award comparison](nba_award_source_audit.csv)
- [MVP ballot coverage and input hashes](mvp_ballot_coverage.csv)
- [Summary and source hashes](gm_backtest.json)

## Reproduce

Start with the [baseline command](../../../docs/nba-grand-master-v1.md). Save the additional source files below and add the corresponding arguments. The original run used Basketball-Reference snapshots for seasons ending 1956 through 1985 and 2025. Those files remain external. Compare hashes against the report if a live source has changed.

| Argument | Input |
| --- | --- |
| `--nba-roster` | [Pinned nba_api roster](https://raw.githubusercontent.com/swar/nba_api/ec190700dab27498b3f75ecac8f932e3a3ee1606/src/nba_api/stats/library/data.py) |
| `--nba-mvp` | [NBA MVP award winners](https://www.nba.com/news/history-mvp-award-winners) |
| `--nba-dpoy` | [NBA DPOY award winners](https://www.nba.com/news/history-defensive-player-of-the-year-winners) |
| `--nba-all-nba` | [Year-by-year All-NBA teams](https://www.nba.com/news/history-all-nba-teams) |
| `--nba-all-defense` | [Year-by-year NBA All-Defensive teams](https://www.nba.com/news/history-all-defensive-team) |
| `--mvp-ballots` | Directory of saved `<season-ending-year>.html` files from [Basketball-Reference award voting](https://www.basketball-reference.com/awards/awards_2025.html) |

The runner also outputs the complete NBA ID crosswalk, player-level qualifications and the SQLite evidence ledger. Use a separate research database for this edition. Certification and release still require a reviewed identity crosswalk, admissible source evidence and explicit owner approval.
