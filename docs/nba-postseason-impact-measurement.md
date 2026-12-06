# Measuring the postseason, and changing nothing

The NBA player rating counts a man's playoff games as evidence for a
career rated from 2018-19 and not for one rated 2001-02 to 2017-18.
Nothing chose that. `src/nba/player_impact.py` estimates the seasons
ESPN's feed does not cover, and its `appearances()` reads
`person_game.season_type = 'regular'`, so the archive holds **not one
estimated playoff grade**. `net_points.season_rows`, which the replay
walks, has no season-type filter at all, so the measured postseason from
2018-19 is evidence and the estimated postseason before it does not
exist.

The same gap is why Conqueror — what share of a playoff run a man was
elite in — cannot be calibrated before 2018-19 by any change to the
Grand Master pilot. See
[the wider impact sample](../reports/nba_titles/impact_wider/README.md).

Austin's ruling on 2026-12-06 was **measure it first, change nothing**.
`scripts/measure_nba_postseason_impact.py` is that measurement.

## What it does

It opens `db/nba.db` **read-only** — `file:...?mode=ro`, and a test
proves the refusal by exercising it with a `DELETE` rather than by
checking that nothing changed afterwards, which passes under `mode=rw`
too. It estimates the postseason in memory and answers three questions.

**1. Is the estimate any good there?** The two models were fitted on
regular-season games. From 2018-19 the postseason is measured, so the
estimate can be checked against the grades it is trying to reproduce,
and against the same model's accuracy on the same seasons' regular games
as a control. Both models are reported for both stages, because
2001-02 to 2008-09 has no `plus_minus` and can only ever use the
box-only one. If the postseason is harder than the regular season, this
is where it shows, and it is the number the decision turns on.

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

## The one change to published code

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

## What this does not decide

Whether to estimate the postseason. That is Austin's, and this is the
evidence for it.

It also does not clear Conqueror on its own. Sixteen of the twenty-four
stored seasons are short of their own schedule, and `season_trial`
publishes no ranking for a season with any rejected regular game, so
only four seasons rank today. Playoff grades for the other twenty would
still be unranked until that is dealt with.
