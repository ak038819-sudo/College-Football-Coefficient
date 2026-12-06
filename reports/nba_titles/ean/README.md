# EAN input audit

The pilot evaluated 1,131 player-seasons from 2018–19 through 2025–26. Rarity remains unscored. All rows retain INSUFFICIENT_DATA, and the provisional GM field remains at 19.

[PR #215](https://github.com/ak038819-sudo/College-Football-Coefficient/pull/215) is the EAN scorer, and it is now the scorer this audit calls. `src/nba/ean.py` is a verbatim copy of that draft; the audit asks its `evaluate` with rarity at its maximum instead of restating the weights and the thresholds, so the `score_ceiling` and `potentially_meets_nonrarity_gates` columns are the scorer's own EAS and verdict. The substitution applies the same weights to the same measured inputs, so the figures below should stand, but THIS AUDIT HAS NOT BEEN RE-RUN: it needs an `nba_player_crosswalk.csv` that is not in the repository. The one arithmetic difference is that the audit measures its inputs as exact fractions and the scorer totals them in float; the highest ceiling measured is nowhere near a gate, so nothing here sits on a boundary that could move.

| Elite-game benchmark | Highest sustained upper bound | Could meet other gates with perfect rarity |
| --- | ---: | ---: |
| 90th percentile | 77.07 | 0 |
| 85th percentile | 81.69 | 2 |
| 80th percentile | 85.28 | 4 |

At the 90th percentile, James Harden's 2018–19 season had the highest sustained score at 77.07, below the separate 80 minimum even though his optimistic total exceeds 95. Jokić's 2021–22 season was the only named validation case in the measured cohort. Its impact percentile was 100 and sustained score was 71.68. The other eight cases are outside measured coverage.

Season impact uses competition rank on the season-reset board, scaled from 100 at first place to zero at last. Sustained excellence weights participation at 60% and the elite-game share at 40%. The elite-game share and game benchmark use appearances of at least 24 minutes. Official appearances bound missing net-point grades using the [Conqueror audit method](../conqueror/README.md). The 85th and 80th percentile scenarios test a component definition that is still in research.

A rarity score of 95 requires an adjusted tail probability of approximately 0.00015849. Even with zero exceedances, a one-sided 95% binomial bound needs 18,901 independent observations to reach that probability. This is a feasibility check under ideal assumptions. Repeated players, era differences and multiple profiles require a validated tail model. The sample cannot establish rarity from counts alone.

## Reproduce

Use the [Conqueror run](../conqueror/README.md) and its input snapshots. The audit checks game, grade and official log fingerprints against that run.

```sh
python -m scripts.audit_nba_ean_inputs \
  --grades /path/to/snapshots --logs /path/to/reconciliation \
  --impact-run /path/to/impact-results --crosswalk /path/to/nba_player_crosswalk.csv \
  --output /path/to/ean-inputs --elite-percentile 90
```

- [Coverage and source fingerprints](summary.json)
- [Named validation cases](validation_cases.csv)

## Calibration status

**Flagged for owner recalibration.** The definition of an elite game for EAN's sustained-excellence component materially changes how many seasons can clear the component gates. The tested 85th and 80th percentiles remain sensitivity cases. Review the benchmark across eras and set it before fitting the rarity model. EAN is held out of the [GM owner review](../review/README.md) while the benchmark and rarity model are unresolved.
