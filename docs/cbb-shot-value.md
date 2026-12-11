# What a shot was worth: our own number off ESPN's plays

Austin's call of 2026-12-09: ESPN's play-by-play may go **into our ratings and
nowhere else**. So the first thing built on the basketball plays is a
measurement of ours, not a copy of theirs. `src/ncaambb/shot_value.py` counts
how often a shot from each distance is made, over the archive rather than from
assumption, and then values each side's shots in a game at those rates.

The difference between what a side's shots were **worth** and what it
**scored** separates a team that generated good shots from a team that had a
hot night. That is the distinction football's xSRDiff draws, and nothing CBBD
sells us can draw it at all, because CBBD publishes no plays.

## Measured, 60 games of 2026-27 (run 48332807147)

| points | band | attempts | made share |
| --- | --- | --- | --- |
| 1 | free throw | 2,605 | 68.8% |
| 2 | 0-4 ft | 1,803 | 56.2% |
| 2 | 4-10 ft | 1,889 | 51.0% |
| 2 | 10-16 ft | 423 | 34.0% |
| 2 | 16-22 ft | 76 | pooled |
| 3 | 16-22 ft | 1,474 | 30.9% |
| 3 | 22-27 ft | 1,560 | 31.7% |
| 3 | over 27 ft | 22 | pooled |

A band under 100 attempts borrows the pooled rate for its point value rather
than publishing one miss as a made share, and the report marks which bands
borrowed. The two-point 10-16 ft band being the worst shot on the floor, worse
than a three, is the long-known mid-range result falling straight out of our
own measurement.

## The geometry is checked, not assumed

ESPN's `coordinate` is undocumented, so reading it as feet with a hoop near
each end is a **claim**. It is measured: a three-point attempt comes from
**22.0 ft** at the median against **4.2 ft** for a two, and **100.0%** of
located shots land inside the court. A run whose grid fails either check
prints why and exits non-zero. A rating computed off a broken grid is worse
than no rating.

Both ends of the court send coordinates, so the far end is mirrored — a layup
at the other rim is a layup, not an 88-foot heave. Free throws carry ESPN's
placeholder instead of a location, so they are their own band with no
distance.

## The check that caught the first attempt

Every point in basketball comes from a shot or a free throw, so the points
this layer attributes to a side have to add up to the score **the archive
already holds** for that side. **117 of 119 sides match exactly (98.3%)**, and
the worst gap is 7 points (team 85 in game 372666, 62 attributed against 69 on
record) — worth a look once a full season is collected, and reported rather
than smoothed over.

That check earned its place immediately. The first real run (48331750965)
reported **every band at 100.0% over 9,862 shots**. ESPN's `scoreValue` is the
value of the shot **attempted** and it is sent on a miss too, so reading it as
points scored made every shot a make. The attributed total came out 20,158
against a real ~9,000, the check failed, and the run refused. A make is
`scoringPlay`: the score changed. My own test had encoded the same wrong
assumption, which is why the suite was green — it now asserts the opposite and
is named after the run that found it.

## A side with no shots is not a side read wrong

Over the whole of 2025-26 (run 48391884675) the furthest-out side was **0
attributed against 102 on record**. That is not a misread: it is a side this
archive holds no shot for.

Two things were wrong with how the check reported it.

* It checked only the sides this layer **holds a row for**, so a side whose
  shots were never stored was not checked at all. The worst failure there is
  — a side missing from the archive entirely — passed in silence while the
  sides around it agreed. Every side of every game this layer has plays for
  is now checked, and a side with nothing stored is a -102, visibly.
* It pooled such a side with the sides that are off by a basket, which hides
  both: the misread, because a -102 dwarfs it in `worst`, and the missing
  side, because it reads as though its shots were read wrong. They are
  reported apart now — `sides_with_nothing_attributed`, and `worst_read`, the
  furthest out of the sides whose shots we do hold, which is the number that
  says whether a shot was **read** right.

The denominator stays the games this layer has plays for. Counting every game
in the archive would report a season as 99% wrong until the last game was
collected.

## What this does not do yet

It does not publish anything. There is no rating table and no export: the
numbers are printed in the run's summary and written to a JSON report beside
it. Turning per-game shot value into a team rating, and holding the fit out on
a season it was not fitted to, is the next step. Thirty mutations of the
judgement calls here are each caught by exactly one test.
