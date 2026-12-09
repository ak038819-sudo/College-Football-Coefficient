# What estimating the postseason would do

Measured 2026-12-06 on `research/nba-grand-master-v1`, run
[47666584333](https://github.com/ak038819-sudo/College-Football-Coefficient/actions/runs/47666584333),
by `scripts/measure_nba_postseason_impact.py`. Austin's ruling was
**measure it first, change nothing**, and nothing was changed: the
database is opened read-only, and a test proves the refusal by exercising
it rather than by checking that nothing changed afterwards.

Method and the code it touches:
[docs/nba-postseason-impact-measurement.md](../../../docs/nba-postseason-impact-measurement.md).

## The gap is not what we said it was

`playoff_grades_stored_anywhere` is **0** over all twenty-six stored
seasons. `player_net_points` holds not one playoff grade. Two filters put
it there and neither was a decision about the rating:
`net_points.crosswalk_games` imports regular-season games only, so ESPN's
measured playoff grades never arrive, and `player_impact.appearances`
estimates `season_type = 'regular'` only, so no playoff game is estimated
either.

[The wider impact sample](../impact_wider/README.md) said the published
rating counts the postseason for a career rated from 2018-19 and not for
one rated earlier. **That was wrong, and it is corrected there.** The
rating is symmetric: no career's postseason counts, in any era. There is
no defect to repair and no published rating has to move.

It also means Conqueror cannot be calibrated from the database path in
**any** season, not only before 2018-19. The earlier Parquet runs could
evaluate playoff runs because they read ESPN's archive directly.

## The postseason is not harder to estimate

The two models were fitted on regular-season games, so this was the open
question. There is nothing in our table to check against, so the check
reads ESPN's archive: the Parquet's playoff grades crosswalked onto our
ids, reusing the import's own player resolution. 14,131 playoff
appearances over 2018-19 to 2025-26, with the same seasons' 201,913
regular-season appearances as the control.

Mean of the eight seasons, on the per-game grade:

| model | stage | offence r | defence r | offence RMSE | defence RMSE |
| --- | --- | ---: | ---: | ---: | ---: |
| box + plus/minus | **postseason** | 0.925 | **0.695** | 3.68 | 5.06 |
| box + plus/minus | regular season | 0.937 | 0.690 | 2.99 | 4.42 |
| box only | **postseason** | 0.922 | **0.429** | 3.75 | 6.33 |
| box only | regular season | 0.934 | 0.450 | 3.07 | 5.45 |

**The estimate holds.** Offence loses about 0.012 of correlation in the
playoffs and 0.69 points per 100 possessions of RMSE. Defence
correlation is unchanged, at 0.695 against 0.690 with plus/minus: it is
higher in the postseason in three of the eight seasons and lower in
five, and no season differs by more than 0.06, so the mean difference of
+0.005 is not a direction. Defence RMSE is worse in the playoffs, 5.06
against 4.42. The box-only model's defence is weak in both stages, 0.43
against 0.45, which is a property of that tier and not of the playoffs.

The worst single postseason is 2020-21 on offence (0.920, RMSE 4.14) and
2024-25 on defence (RMSE 6.32). The best is 2019-20, where the
postseason beat its own regular season on both halves — the Orlando
bubble, where there was no travel and no crowd.

## What it would add

28,653 playoff appearances, 1,412 games, 2001-02 to 2017-18, against
zero stored today. 186 to 215 people a season.

| seasons | model | appearances | games |
| --- | --- | ---: | ---: |
| 2001-02 to 2007-08 | box only | 11,392 | 578 |
| 2008-09 to 2017-18 | box + plus/minus | 17,261 | 834 |

## How far published ratings would move

Two whole replays over the same archive, one as published and one with
the estimated playoff grades folded into the walk in date order.

| | |
| --- | ---: |
| careers compared | 3,633 |
| careers that do not move at all | 2,792 |
| median absolute move | **0.0 Elo** |
| ninetieth percentile | 2.3 Elo |
| largest | 101.4 Elo |

The three largest moves — Luis Montero 101.4, Pape Sy 92.9, Patrick
Ewing Jr. 86.5 — are men whose entire graded record is a handful of
games, so a playoff appearance is a large share of it. All three are
below `ELIGIBLE_MINUTES`, so they are provisional and appear on no board.
The largest moves among real careers are Scott Machado at −60.2, Xavier
Silas at +50.4, Karl Malone at **−31.4** and Jason Kidd at **−15.2**.
That Malone and Kidd move down sits with how both are remembered, but
two careers are an anecdote and not a finding.

## What is still open

**Whether to do it.** That is Austin's.

**Doing it for 2001-02 to 2017-18 alone would create the asymmetry the
earlier reading thought already existed.** Carrying the postseason for
every season means importing ESPN's playoff grades too, which is a
change to `net_points` and not to the estimator.

**It would not clear Conqueror on its own.** Sixteen of the twenty-four
stored seasons are short of their own regular schedule, and
`season_trial` publishes no ranking for a season with any rejected
regular game, so four seasons ranked when this was written (twelve are evaluated and fourteen bounded since the floor-time fix of 2026-12-09). Playoff grades for the other
twenty would still be unranked until that is dealt with. See
[the wider impact sample](../impact_wider/README.md).

## Reproduce

```sh
gh workflow run nba-refresh.yml -f publish=false -f postseason_measure=true
```

Report-only and off by default. The CSVs go to `RUNNER_TEMP`;
`validation.csv`, `coverage.csv` and `biggest_movers.csv` are printed
into the step summary, which is on the run page and **not** in
`gh api .../jobs/<id>/logs`. The summary itself is in the job log.
