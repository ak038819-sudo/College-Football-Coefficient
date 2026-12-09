# What the wider impact sample actually found

Conqueror and EAN are flagged for recalibration and the reports blamed the
thresholds. The thresholds are not the problem. The sample was, in two
ways that nothing had measured — and one of the two turned out to be a
bug in the pilot, now fixed.

The pilot now reads our own `player_net_points` instead of ESPN's
published Parquet (`src/nba/titles/impact_source.py`), so every stored
season enters it rather than the eight ESPN carries. Runs 47643533523
and 48344683289 on `research/nba-grand-master-v1`, against the archive
each run built, with no certification issued and nothing written.

**Where it stands after the fix: twenty-six seasons rank instead of four,
2,465 ranked player-seasons instead of 577, and both Jokić and Giannis
reach a third norm. Conqueror is still uncalibratable, because no playoff
game is graded in any season.** Finding 2 has the measurement.

## Finding 1: there is not one PLAYOFF grade in the table, in any season

**CORRECTED 2026-12-06** by [the postseason
measurement](../postseason/README.md).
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

## Finding 2: a thirty-second tolerance was rejecting four seasons in five

**CORRECTED 2026-12-09.** This section first reported that sixteen of
twenty-four seasons were short of their own schedule and that only four
seasons could be ranked. The shortfall was real but tiny; what cost the
other twenty seasons was a guard in the pilot, not missing data.

`impact.inspect_games` allowed a club's floor time thirty seconds either
side of a full game. ESPN's measured grades carry real seconds, but
`person_game.minutes` is WHOLE MINUTES from 2005-06 on, so an estimated
season's eleven-man club adds to 240 minutes give or take a couple and
the guard threw the game out as `team_minutes_disagree`. Measured in
[run 48338260667](https://github.com/ak038819-sudo/College-Football-Coefficient/actions/runs/48338260667)
and reproduced from the committed people export: **985 of 1,218 games in
2005-06, 772 of 990 in 2011-12, and 950 to 996 a season from 2005-06 to
2017-18** — and none at all in 2001-02..2003-04 or 2018-19, which is
exactly the set of seasons that used to rank. The offsets were 60, 120
and 180 seconds: roundings, not absent players.

`minute_slack` now reads its input's precision — thirty seconds where any
appearance is not a multiple of sixty, half a minute a man where every one
is, which is the most each can be out by when the roundings do not cancel.
A missing starter is thirty minutes, far outside either. Mutation-checked
four ways, including per-club rather than pooled slack.

**FLAGGED FOR FURTHER REVIEW** (Austin, 2026-12-09: "good enough for now").
Half a minute a man is the worst case, where no two roundings cancel, so
the tolerance is loose by design and a measured bound would be tighter.
See [the doc](../../../docs/nba-grand-master-v1.md#flagged-for-further-review-the-appearance-precision-tolerance)
for the four open questions. Nothing certifies on it; what it affects is
the cutoffs below and the two provisional third norms.

### What the twenty-six seasons actually look like

Measured in
[run 48344683289](https://github.com/ak038819-sudo/College-Football-Coefficient/actions/runs/48344683289),
after the fix. `season_trial` ranks a season outright when every regular
game carries a grade (`evaluated`), and otherwise bounds the missing
observations' effect on the elite cutoff (`bounded`):

| | seasons | |
| --- | ---: | --- |
| evaluated | 12 | 2002, 2003, 2004, 2008, 2009, 2010, 2012, 2015, 2016, 2019, 2021, 2023 |
| bounded | 14 | 2005, 2006, 2007, 2011, 2013, 2014, 2017, 2018, 2020, 2022, 2024, 2025, 2026, 2027 |

**2,465 ranked player-seasons, against 577 before.** Every one of the
twenty-six seasons now reaches the ranking stage and carries a measured
elite-grade cutoff, from 5.06 in 2001-02 to 9.56 in 2026-27. The
remaining regular-game rejections are 0 to 12 a season: twelve in 2005-06
and one to eight elsewhere, half of them `missing_or_unexpected_team` and
half genuine minute disagreements.

### What it does to the standing GM result

Both of the two players the earlier runs could not settle now reach a
third norm from the impact pilot on the wider sample:

- **Nikola Jokić** — prior norms CNS, SOV, plus provisional **ASC and STD**.
- **Giannis Antetokounmpo** — prior norms CNS, SOV, plus provisional **STD**.

Giannis dropped to two norms under the looser cohort in the Parquet runs;
on twenty-six seasons he does not. Positive impact paths across the whole
roster: ASC 3, BAS 2, STD 4.

**Finding 1 is untouched by any of this.** No playoff game is graded in
any season — every one is rejected as `playoffs:missing_or_unexpected_team`,
now visible game by game — so Conqueror still cannot be calibrated from
the database path, and EAN's elite-game component still has no postseason
to read. That is a data question, settled in
[the postseason measurement](../postseason/README.md), and it is Austin's
call.

## What this changes about the calibration question

Asking for an EAN elite-game benchmark is now a reasonable question: the
cutoff is measured in all twenty-six seasons rather than one. Asking for a
Conqueror threshold is still asking for a guess, because the postseason is
ungraded everywhere.

## Where the numbers above are

Nothing is committed under this directory but this page. The run writes
its CSVs to the runner's temporary directory and prints the summary and
the full `sensitivity.csv` into the job's step summary, which is where
the per-scenario cutoffs are:
[run 48344683289](https://github.com/ak038819-sudo/College-Football-Coefficient/actions/runs/48344683289).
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
