# Grand Master v1.0 award backtest

The award-only run identified **three research GM cases** among 2,642 canonical profiles. Michael Jordan, LeBron James and Tim Duncan each had three independently qualifying award-based norms in the matched source snapshot. The run used HoopsHype records through 2025–26. It created zero certifications.

| Norm | Research qualifiers | Unresolved among canonical profiles | What the run could use |
| --- | ---: | ---: | --- |
| Sovereign | 9 | 1,332 | MVP winners. One player also met the five-top-three pathway using five wins. The snapshot has no full MVP ballots. |
| Bastion | 18 | 2,624 | Defensive Player of the Year and All-Defensive First Team. Defensive impact remains unresolved. |
| Consensus | 20 | 556 | All-NBA First, Second and Third Team selections, with Third Team availability beginning in 1988–89. |
| ASC, STD, CON, SCR, ARC, CMP, EAN | 0 observed | 2,642 each | Their inputs were outside this award research run. |

| Count of observed qualifying norms | Players |
| ---: | ---: |
| 0 | 2,611 |
| 1 | 18 |
| 2 | 10 |
| 3 | 3 |
| 4–10 | 0 |

## Coverage

- The player export contains 2,642 canonical keys and 2,576 profiles with at least one archived regular-season game. The observed playing spans are bounded by archive coverage, which starts in 2001–02. Earlier award evidence can extend the observed span.
- Of 1,403 relevant award records, 788 matched Elocast keys. The remaining 615 records span 152 unmatched source labels. These labels include Larry Bird, Magic Johnson, Bill Russell, Wilt Chamberlain, Kareem Abdul-Jabbar and Dennis Rodman. Their source rows remain in the unresolved identity report.
- Identity resolution reused Elocast's award name and birth-year matching rules. Alias-linked identities are held for review. The award-only source has no official ballot or independent archive completeness attestations.
- A source-season slot check requires one unique name for a single-winner award, or at least five for an All-NBA or All-Defensive team, with no unresolved award row. A checked slot is an operational coverage screen. Negative observations in research remain subject to independent source verification.
- All-NBA availability varies by era. The JSON includes results by observed start decade and archive career length. A player's actual NBA debut may precede the observed start.

## Selectivity and overlap

| Pair | Shared qualifiers | Jaccard overlap |
| --- | ---: | ---: |
| SOV / BAS | 3 | 0.125 |
| SOV / CNS | 7 | 0.318 |
| BAS / CNS | 9 | 0.310 |

All three observed research GM cases depend on SOV + BAS + CNS. The observed recipient counts fall below the research targets of roughly 30 GMs and 40–50 recipients per conventional norm. Historical identity gaps, absent ballots and seven unevaluated norms prevent a meaningful full-system comparison. EAN selectivity and contribution remain unmeasured. The award pathway sensitivity in the JSON measures how many observed recipients each pathway uniquely contributed. For example, 11 Bastion recipients rely on the All-Defensive First Team pathway and four rely on the DPOY pathway. Threshold sensitivity and the effect of alternative sporting thresholds should wait for source and identity coverage sufficient to interpret the comparisons.

## Review files

- [Norm recipients](norm_recipients.csv)
- [Unresolved award identities](unresolved_award_identities.csv)
- [Historical source coverage](historical_coverage.csv)
- [Norm overlap](norm_overlap.csv)
- [Named stress cases](stress_cases.csv)
- [Full aggregate metrics](gm_backtest.json)
- [Reproduction and certification notes](../../docs/nba-grand-master-v1.md)
