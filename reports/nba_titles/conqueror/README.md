# Conqueror cutoff bounds

The pilot now has a decisive baseline result for 897 observed player-team playoff runs across eight seasons, up from 566 runs across five seasons. No run reaches 86.5%, even with favorable assumptions about the missing grades. No new Grand Master cases emerge. The combined research field remains at 19, with certification pending.

| Season | Previously blocked runs evaluated | Best possible elite rate under the baseline |
| --- | ---: | --- |
| 2023–24 | 113 | Nikola Jokić, 4 of 12 (33.3%) |
| 2024–25 | 100 | Nikola Jokić, 5 of 14 (35.7%) |
| 2025–26 | 118 | Victor Wembanyama, 9 of 23 (39.1%) |

Jokić's 7 of 14 in 2018–19 remains the highest baseline rate in the pilot. Lowering the elite-game cutoff to the 85th percentile or allowing eight-game runs produced no candidate. These are results for the current Net Points pilot. They do not validate the Conqueror rule across the league's full history.

## How the incomplete sample is evaluated

The three seasons have 12 regular-season games rejected by the grade audit. The refreshed 2025–26 player-box snapshot matches the previous snapshot, and the saved daily extracts from March 12–14 still omit both missing game IDs. The separate [reconciliation report](../reconciled/README.md) records player-level differences. The game grades remain incomplete.

Exclude the full rejected games from the regular-season cutoff sample. Use every recorded positive-minute NBA appearance in those games as an upper bound on how many grade observations could enter the sample, even though the actual trial also requires 24 minutes. Compare the known grade distribution with two extremes, placing all potentially missing observations below or above the observed grades. This bounds the nearest-rank percentile for any number or values of missing observations up to that ceiling. No missing grade is imputed.

For the postseason, a performance at or above the upper cutoff bound is guaranteed elite. A performance at or above the lower cutoff bound could be elite. A player stays unresolved when the two elite counts straddle the required number. A rejected playoff game is conservatively counted as a potential elite game only. The denominator is still the team's full playoff campaign. All three newly evaluated seasons have complete playoff game grades.

| Season | Maximum unknown regular-season observations | 90th-percentile interval |
| --- | ---: | --- |
| 2023–24 | 173 | 9.207 to 9.758 |
| 2024–25 | 36 | 9.459 to 9.566 |
| 2025–26 | 43 | 9.302 to 9.445 |

Replay the [season-total reconciliation](../reconciled/README.md) with the current runner and the same snapshots. The numerical interval uses exact values internally and rounds only for reporting.

- [Season coverage and cutoff bounds](season_coverage.csv)
- [Previously blocked playoff runs](recent_campaigns.csv)
- [Sensitivity results](sensitivity.csv)
- [Run summary and source fingerprints](impact_summary.json)

## Calibration status

**Flagged for owner review.** The highest baseline run was 50% against the approved 86.5% requirement. The [sensitivity report](sensitivity.csv) records zero passes under the additional tested game thresholds and run lengths. Conqueror remains unresolved for certification pending calibration review.
