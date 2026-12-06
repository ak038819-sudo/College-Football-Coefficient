# Measuring the postseason, and changing nothing

**No career's postseason counts, in any season.** `player_net_points`
holds not one playoff grade. Two separate filters put it there and
neither was a decision about the rating: `net_points.crosswalk_games`
places regular-season games only, so ESPN's measured playoff grades are
never imported, and `player_impact.appearances` reads
`person_game.season_type = 'regular'`, so no playoff game is estimated
either.

An earlier reading of this, in `reports/nba_titles/impact_wider/` and in
the first version of this document, said the published rating counts the
postseason for a career rated from 2018-19 and not for one rated
earlier. **That was wrong.** `net_points.season_rows` has no season-type
filter, which is what the claim rested on, but there is nothing of that
stage in the table for it to walk. The layer is symmetric; it is just
blind to the playoffs throughout. The measurement run proved it:
`playoff_grades_stored_anywhere` is zero over every stored season.

The same gap is why Conqueror — what share of a playoff run a man was
elite in — cannot be calibrated from our own table in **any** season,
not just before 2018-19. The Grand Master pilot's earlier Parquet runs
could evaluate playoff runs because they read ESPN's archive directly;
the database path reads `player_net_points`, which has no playoff grade
at all. See
[the wider impact sample](../reports/nba_titles/impact_wider/README.md).

Austin's ruling on 2026-12-06 was **measure it first, change nothing**.
`scripts/measure_nba_postseason_impact.py` is that measurement, and the
numbers it came back with are in
[reports/nba_titles/postseason/](../reports/nba_titles/postseason/README.md).

## What it does

It opens `db/nba.db` **read-only** — `file:...?mode=ro`, and a test
proves the refusal by exercising it with a `DELETE` rather than by
checking that nothing changed afterwards, which passes under `mode=rw`
too. It estimates the postseason in memory and answers three questions.

**1. Is the estimate any good there?** The two models were fitted on
regular-season games, so this is the number the decision turns on. There
is nothing in our own table to check against, so the check reads ESPN's
archive directly: `espn_playoff_grades` crosswalks the Parquet's playoff
grades onto our ids, reusing the import's own player resolution rather
than deciding it again, and the estimate is scored against them. The
same seasons' regular games are the control, so a postseason that is
harder shows as a difference and not as a number with nothing beside it.
Both models are reported for both stages, because 2001-02 to 2008-09
carries no `plus_minus` and can only ever use the box-only one.

**2. How much evidence would it add?** Appearances, games and people per
season over 2001-02 to 2017-18, beside the grades already stored for
that season — which is zero for every one of them.

**3. How far would published ratings move?** Two whole replays over the
same archive, one exactly as published and one with the estimated
playoff grades folded into the walk in date order, and the distance
between the ratings they end on: the median, the ninetieth percentile,
the largest, and the men who move most by name.

Nothing is inserted, updated or deleted. A test runs the whole script
over a small archive and asserts the database file is unchanged byte for
byte.

## The changes to published code

`net_points.crosswalk_games` takes a `stage` that **defaults to the
regular season**, and `ingest_season` passes nothing, so the import
cannot reach another stage by accident; a test asserts that the only
writer never names one.

`player_impact.appearances` and `estimate_season` take a `season_type`,
which **defaults to the regular season**, so the published layer behaves
exactly as it did. `estimate_season` also takes an `evidence` override,
because `evidence_for` returns None for a measured season — the rule
that stops the published layer estimating over a measurement — and
naming a model is the only way to check an estimate against the grades
it is meant to reproduce. `replace_season` is still the only writer and
still stores the regular season alone.

## How to run it

```sh
gh workflow run nba-refresh.yml -f publish=false -f postseason_measure=true
```

Report-only, off by default, after the player replay so the published
rating it measures against is the one that run built. Its CSVs go to
`RUNNER_TEMP`; `validation.csv`, `coverage.csv` and `biggest_movers.csv`
are printed into the step summary, which is on the run page and **not**
in `gh api .../jobs/<id>/logs`.

## What estimating it would mean

Because no season has a measured playoff grade, estimating 2001-02 to
2017-18 alone would CREATE the asymmetry the earlier reading thought
already existed: those careers would carry a postseason and the modern
ones would not. Carrying the postseason for every season means importing
ESPN's playoff grades too, which is a change to `net_points` and not to
the estimator.

## What this does not decide

Whether to estimate the postseason. That is Austin's, and this is the
evidence for it.

It also does not clear Conqueror on its own. Sixteen of the twenty-four
stored seasons are short of their own schedule, and `season_trial`
publishes no ranking for a season with any rejected regular game, so
only four seasons rank today. Playoff grades for the other twenty would
still be unranked until that is dealt with.
