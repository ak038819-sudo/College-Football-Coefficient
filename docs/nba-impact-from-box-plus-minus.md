# Player impact before our archive begins

Player impact is a replay over individual appearances: each one carries
its own grade, and the possessions behind it are its weight. Two sources
feed it today — ESPN's measured net points from 2018-19, and a box-score
estimate from 2001-02 — and both stop at 2001-02 for the same reason.
That is where our NBA archive starts. There is no per-player per-game row
before it anywhere we can reach: the Kaggle historical set carries team
games back to 1946-47 and **no player box scores at all**.

Basketball Reference's Box Plus/Minus is a season number, and it is
already the shape this rating wants: points per 100 possessions above
league average, split into an offensive and a defensive half. It reaches
**1973-74**, as far back as it can — it needs turnovers and minutes, and
the league recorded neither earlier.

## What it is worth

Measured against the season's own possessions-weighted measured grade, on
the 1,388 player-seasons where BPM and ESPN's grades overlap:

| input | overall | offence | defence | reaches |
| --- | ---: | ---: | ---: | --- |
| BPM / OBPM / DBPM | **0.909** | 0.90 | 0.72 | 1974 |
| VORP | 0.857 | — | — | 1974 |
| WS/48 | 0.801 | 0.82 | 0.61 | 1952 |
| PER | 0.794 | — | — | 1952 |

For comparison, the existing box-score estimate scores 0.90 on the
rating where plus/minus is available (2008-09 on) and 0.82 where it is
not, measured on the finished rating rather than the grade — close
cousins of the figures above, not the same statistic.

Win Shares reaches 1946-47 and is not used. It scores lower, its
defensive half lower still, and it is a cumulative volume measure, so a
rate per 100 possessions cannot read it without inventing the
denominator. **1974 is the source's floor, not a choice.**

## The fit, as it actually came out

Run 47618661223, on the real archive, 1,615 player-seasons joined over
the four overlapping seasons. Nothing was dropped for an ambiguous name:
2,022 measured rows are from seasons past the archive's end and 60 are
men it does not carry.

| side | line | held out 2019 | 2020 | 2021 | 2022 |
| --- | --- | ---: | ---: | ---: | ---: |
| offence | `+0.6839 * obpm - 0.0185` | 0.908 | 0.918 | 0.926 | 0.904 |
| defence | `+0.5911 * dbpm + 0.0335` | 0.686 | 0.665 | 0.673 | 0.719 |

The slopes confirm the scale: BPM is about 1.5 times wider than ESPN's
grades, and a straight copy would have overstated every extreme in fifty
years of history.

## 500 minutes, or it is not evidence

BPM over a handful of minutes is not a small number, it is a wild one.
Ungated, the 9,736 graded player-seasons from 1974 to 2001 run from
**-60.8 to +61.1**, and every extreme of that comes from under 100
minutes played. At the 500-minute floor the replay already uses to decide
whether a man may be ranked, 7,274 remain, with a spread of 1.73 and a
range of -6.0 to +8.5 — beside ESPN's measured spread of 1.97 and maxima
of 8 to 9.5. That is the check that the rescaled grades land on the right
scale, and it is the reason the floor is not optional.

## A season is one step of the replay

A season-level grade is one step, with the season's possessions as its
exposure. The rating therefore moves once a season in these years instead
of 82 times. That is a real coarsening, it is as fine as the evidence is,
and it is not hidden: every row carries `evidence` =
`estimated-season-bpm`, its own tier, distinct from the two values that
both mean a box-score line was read. 2002 onward is untouched.

Defence is the weak half here as everywhere in this layer — 0.72 against
0.90 for offence. Better than the box-only estimate's 0.56, and well
short of a measurement.

## The fit runs in CI, and nothing refits on a schedule

The per-season measured grades live in the NBA archive, which is rebuilt
from the provider's feeds and is not committed, so the fit can only run
where the archive is. `nba-refresh.yml` carries a `fit_bpm` input, off by
default, that runs `src.nba.fit_bpm_impact --dry-run` after the
net-points import and prints the two lines and a held-out score for each
overlapping season into the job log. The coefficients are read out of
that log and committed to `config/nba_bpm_impact.json` by hand.

A pipeline that refitted on a schedule would change what fifty years of
historical ratings mean on a night nobody is watching. The box-score
estimate and the club model both follow the same rule.

Each overlapping season is held out in turn and the model is scored on
the season it did not see. The target is the season's **own** grade, not
the rating it ends on: a season-end rating is a career quantity that
carries every earlier season inside it, so fitting against it would be
fitting partly against a player's past.

## The archive

`data/nba/impact/player_advanced.csv` is the NBA and BAA rows of
Basketball Reference's advanced season statistics, pinned by upstream
commit with digests in `player_advanced.json` beside it. Every column is
kept. It lives under `data/`, which `_config.yml` excludes, so GitHub
Pages does not publish it.

Reproduce it:

```sh
curl -fsSL "$(python -c 'import json;print(json.load(open("data/nba/impact/player_advanced.json"))["upstream_url"])')" \
  -o /tmp/advanced.csv
sha256sum /tmp/advanced.csv   # must match upstream_sha256
```
