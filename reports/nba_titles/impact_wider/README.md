# What the wider impact sample actually found

Conqueror and EAN are flagged for recalibration and the reports blamed the
thresholds. The thresholds are not the problem. The sample is, and it is
smaller than it looks in two ways that nothing had measured.

The pilot now reads our own `player_net_points` instead of ESPN's
published Parquet (`src/nba/titles/impact_source.py`), so every stored
season enters it rather than the eight ESPN carries. Run 47643533523 on
`research/nba-grand-master-v1`, against the archive that run built, with
no certification issued and nothing written.

## Finding 1: there is not one PLAYOFF grade in the table, in any season

**CORRECTED 2026-12-06** by the measurement in
[docs/nba-postseason-impact-measurement.md](../../../docs/nba-postseason-impact-measurement.md).
The first version of this section said the archive holds playoff grades
for 2018-19 onward and for no season before it, and that the published
rating therefore counts the postseason for a modern career and not for a
historical one. **The second half of that was wrong.**

`player_net_points` holds no playoff grade in any season. Two filters put
it there. `src/nba/player_impact.py` estimates
`pg.season_type = 'regular'` only, so no playoff game is estimated; and
`net_points.crosswalk_games` places regular-season games only, so ESPN's
measured playoff grades are never imported either. `season_rows` has no
season-type filter, which is what the earlier claim rested on, but there
is nothing of that stage in the table for it to walk.

So the published rating is SYMMETRIC: no career's postseason counts, in
any era. There is no defect to repair in it, and the ratings do not have
to move.

**Conqueror cannot be calibrated from the database path in any season.**
It asks what share of a playoff run a man was elite in, and
`impact_source` reads `player_net_points`, which has no graded playoff
game to count. The earlier Parquet runs could evaluate playoff runs
because they read ESPN's archive directly. Neither can EAN's elite-game
component reach further back than the rankings do.

## Finding 2: sixteen of twenty-four seasons are short of their own schedule

Measured against each season's own `game` rows, counting the regular-season
games that carry no grade at all:

| season | missing | season | missing |
| --- | ---: | --- | ---: |
| 2004-05 | 2 | 2019-20 | 3 |
| 2005-06 | 12 | 2020-21 | 32 |
| 2006-07 | 2 | 2021-22 | 11 |
| 2010-11 | 1 | 2022-23 | 1 |
| 2012-13 | 5 | 2023-24 | 2 |
| 2013-14 | 1 | 2024-25 | 5 |
| 2016-17 | 1 | 2025-26 | 6 |
| 2017-18 | 1 | 2026-27 | 898 (in progress) |

The other eight seasons are complete. `impact.season_trial` treats ANY
rejected regular-season game as grounds to publish no ranking at all
(`valid_regular`), so of the twenty-four seasons **four** come out ranked:
2001-02, 2002-03, 2003-04 and 2018-19, carrying 577 ranked player-seasons
between them.

That rule is defensible — a league-wide ranking taken from part of a
season ranks nobody — but it means the impact norms that read rankings
stand on four seasons, not eight and not twenty-four, and the committed
results do not say so because the Parquet path never saw a season it
could not complete.

## What this changes about the calibration question

Asking for a Conqueror threshold or an EAN benchmark now would be asking
for a number fitted on 2018-19 alone. Two things have to happen first,
and the first of them is a decision:

1. **Estimate the postseason.** `player_impact` would read playoff
   appearances with the same features and the same committed
   coefficients. It gives Conqueror seventeen more seasons of playoff
   runs and it also repairs the published inconsistency above — at the
   cost of moving every player rating from 2001-02 to 2017-18.
2. **Decide what an incomplete season may still be used for.** The pilot
   already bounds a missing observation's effect on the elite cutoff
   (`missing_sample_bound`); it does not use that machinery to admit a
   season whose ranking is a game or two short. A season missing one game
   of 1,230 and a season missing 32 are not the same claim.

## Where the numbers above are

Nothing is committed under this directory but this page. The run writes
its CSVs to the runner's temporary directory and prints the summary and
the full `sensitivity.csv` into the job's step summary, which is where
the per-scenario cutoffs are:
[run 47643533523](https://github.com/ak038819-sudo/College-Football-Coefficient/actions/runs/47643533523).
They are not committed because they would be committed generated data
that no gate rebuilds, and because the two findings above say the
measurement should be rerun once the postseason question is settled
rather than read as a result.

## Reproduce

Nothing but the archive is needed, which is the other thing that changed:
the Parquet runs require an `nba_player_crosswalk.csv` that is not in this
repository, and the database path derives the join from the grades.

```sh
gh workflow run nba-refresh.yml -f publish=false -f gm_impact=true
```
