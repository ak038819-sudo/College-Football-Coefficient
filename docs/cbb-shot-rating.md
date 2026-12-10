# A team rating from what its shots were worth, and whether it beats Elo

[`cbb-shot-value.md`](cbb-shot-value.md) says what one side's shots in one
game were worth, at made-rates counted out of the archive. That is not yet a
rating. A side that took good shots against the worst defence in the country
has told us less than one that took them in a conference final, so the
per-game numbers have to be opponent-adjusted before they mean anything about
a team.

`src/ncaambb/shot_rating.py` does that, and then asks the only question worth
asking about a new number: **does it beat the Elo this project already has?**

## The model

Every team gets an attack and a defence, fitted so that

```
shot value = mean + attack(team) - defence(opponent) + home
```

explains what each side's shots were worth. A team's rating is attack plus
defence, in expected points a game.

The fit is **coordinate descent with a ridge in units of games**: at
`RIDGE = 6.0`, a team with six games' worth of evidence is shrunk halfway to
average. Attack and defence are shrunk towards **zero, never towards the
mean**, so a team with two games is reported near average rather than at the
top of the table. The ridge is chosen rather than fitted, and `--ridge`
exists so the choice can be measured rather than defended.

**No numpy.** It is not in this project's requirements and nothing else in
`src/` imports it, so a ridge solved by matrix inversion would run on a
developer's machine and fail on a runner. Coordinate descent suits the shape
of the problem anyway — one unknown per team per side — and is checked against
synthetic games whose true attack and defence the test chose.

### The level is not identified, so it is pinned

Adding the same constant to **every** attack and **every** defence changes no
prediction, because a prediction uses attack minus the *opponent's* defence
and the two cancel. Left alone, the rating's level drifts with how many
passes the fit happened to run. The attacks are centred on zero at the end,
and the league average sits in `mean` where it can be read.

## The comparison with Elo

The archive already carries an Elo that was fitted and held out
([`basketball-elo.md`](basketball-elo.md), Brier 0.18656). A new number is worth
publishing only if it predicts games Elo got wrong.

So the module fits on the games before a cutoff — the last fifth of the
season's dates, `HELD_OUT_FROM = 0.8`, the same shape of test the Elo
settings were chosen under — and scores the games after it against Elo's own
expectation on exactly the same games.

The blend is deliberately small: a logistic on an intercept, **Elo's own
log-odds**, and the difference in shot rating. Elo enters as log-odds rather
than as a rating gap so that weights of `(0, 1, 0)` reproduce Elo exactly and
**the fit starts from the thing it has to beat**. A fit that finds nothing can
therefore do no worse than Elo, and a test asserts it.

Under `MIN_BLEND_SAMPLES = 200` training games the blend is not fitted at all
and falls back on Elo, with a line in the report saying so. One sample ran
away to an intercept of +11.4 and an Elo weight of 0.

### Fitted by Newton steps, not gradient descent

On a fixed step size the answer depended on the **scale** of the shot gap: a
rating in points and the same rating per hundred possessions gave different
weights, and on pure noise one of them froze at +0.37 that more iterations
never moved, where the converged answer was -0.005. A Newton step is scale
free, so the weight is a property of the data and not of the units. The 3x3
system is solved by Gaussian elimination and a singular one is refused rather
than defaulted.

A step is taken only if it **improves the deviance**, halved up to
`HALVINGS = 30` times; otherwise the last weights that did stand are kept and
the fit stops. Without that guard the weights reached ~1e7 with the deviance
going the wrong way.

## The sign of a Brier difference is not a result

The first whole-season run (48405647531) reported that it beats Elo by
**0.00562** over 524 held-out games, with nothing on how sure that was. A
difference with no error on it is a direction, not a measurement.

Both models score the **same** games, so the improvement is **paired**: what
matters is the spread of the per-game difference, not the spread of either
model's Brier, which is far larger and answers a different question. The mean
per-game gain, its standard error and its t are reported, along with how many
of the games actually improved.

And the verdict is gated on it. An improvement smaller than `CONFIDENT_T`
(2.0) standard errors is reported as **not yet better, whatever its sign**,
and a report carrying no error at all does not get to claim a win. Being
*behind* is still said plainly however small the error.

The arithmetic is pinned to numbers in the tests, because the two plausible
wrong answers both look reasonable: dividing by `n` rather than `n - 1`, and
reporting the standard **deviation** instead of the standard **error**. The
second overstates the uncertainty by the square root of the sample size,
which on this season would turn a real improvement into "within the error".

## And how often it helps is not how much

With the error in, the real season (run 48443924881) gave **two measures that
disagree, and that is the finding**:

| measure | value | over the bar? |
| --- | --- | --- |
| mean gain in Brier | +0.00562 +/- 0.00291, **1.9** standard errors | no |
| games it was the better of the two on | **336 of 524**, +6.5 standard errors from a coin | yes, by a long way |

A Brier **mean** is dragged by a handful of games the blend got badly wrong.
The **sign test** asks whether the rating is right more *often*, which a few
bad nights cannot fake. They answer different questions, so both are
reported, neither stands in for the other, and the report says in words when
they do not agree.

Ties are excluded from the sign test rather than split: a game both models
scored identically is evidence about neither, and splitting it pulls every
verdict towards a coin.

## What this got wrong, and the fix

* **The held-out test read the future.** The shooting rates are part of the
  model, so fitting them on every shot in the season meant what a shot was
  worth depended on how the games being scored turned out. The cutoff is now
  settled first, from the dates alone; the rates are fitted on the shots up
  to it, and that frozen model values every shot on both sides of the line.
  The report prints how many shots fitted the rates against how many there
  are in all. Found by Codex on PR #276.
* **Neutral-site games were dropped entirely**, because the sample was
  selected on `at_home`. The window this comparison scores is the end of the
  season, so what it dropped was the conference and NCAA tournaments — most
  of what was left to score. Home advantage and home identity are now
  separate fields: the advantage term still sees nobody at a neutral site,
  and the one sample a game is taken from the side the archive and Elo call
  home, neutral or not. Found by Codex on PR #276.
* **`elo_expectations` was handed the wrong config shape.**
  `build_ratings.load_config` returns the whole payload and `elo.replay`
  wants its fitted `elo` section. It raised `KeyError: 'k'` on the real
  archive (run 48391884675) after the collection it depends on had already
  spent an hour fetching, and no test caught it because nothing drove the
  function — every test reached the maths under it with rows it built itself.
  That is the same shape of miss as the two `src/nfl` modules that reached
  main with a broken `main()`. It is driven for real now.

## Running it

The step is `Rate the teams on it, and test it against Elo` in
`.github/workflows/cbb-plays.yml`, after the collection and the shot
measurement. **Pass `limit` explicitly for a real season**: the workflow's
default is 60 games, which gives four teams, two training games and a blend
that falls back on Elo.

Nothing is published. The numbers go to the job summary and a JSON report,
which is what Austin's "into our ratings only" means while the rating is
still being measured.
