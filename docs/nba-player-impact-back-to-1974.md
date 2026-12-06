# The player rating from 1973-74

Elocast's NBA player rating is a possession-weighted average of how many
points a man's club was worth above average with him on the floor, and
until now it began in 2001-02. That is not where basketball begins; it is
where our box-score archive does.
[`docs/nba-impact-from-box-plus-minus.md`](nba-impact-from-box-plus-minus.md)
measured a way past it: Basketball Reference's Box Plus/Minus, which
reaches 1973-74, predicts a season's own measured grade at r = 0.91 on
offence and 0.69 on defence once rescaled onto ESPN's scale. This is what
puts it in the rating.

## What changed

- `src/nba/season_impact.py` reads the pinned archive at
  `data/nba/impact/player_advanced.csv`, grades every player-season
  1973-74 to 2000-01 through the committed coefficients in
  `config/nba_bpm_impact.json`, and stores it in `player_season_impact`
  (schema 8).
- `src/nba/player_elo.py` walks that table as **one step a season** and
  the existing per-appearance grades as before. `FIRST_SEASON` is now
  1974; `APPEARANCE_FIRST_SEASON` is 2002.
- The export publishes `player_evidence` and
  `player_estimate_accuracy` in the manifest, and the player page draws a
  warning above any career table that includes a season-level season.

## A season is one step, and that is the real cost

The replay weighs each step by the possessions behind it and forgets at a
fixed rate (`HALF_LIFE_POSSESSIONS = 2000`). A night is a step from
2001-02 on. Before that, a season is.

Nothing reachable from here carries a per-player per-game row before
2001-02 — the Kaggle historical set that reaches 1946-47 has team games
and no player box scores at all — so this is as fine as the evidence is.
It means the rating moves once a year in those seasons, there is no game
log under them, and a 1986 row and a 2024 row on one page are two
different resolutions. The page says so, above the table.

## Who a 1970s season belongs to

Our people layer is ESPN's and begins in 2001-02, so most of these men do
not exist in `person` at all. They are given an identity of their own,
keyed on the source's own player id and **negated**: `nba:bref:player:-4219`
with `athlete_id` -4219. The sign is the entire collision argument, and it
survives either provider renumbering.

A career that **crosses** the boundary is the hard half, and getting it
wrong raises nothing. Kobe Bryant played from 1996-97; filing his five
early seasons under a historical identity would restart his rating in
2001-02, which is the exact thing this layer exists to prevent. So a
source career still running in 1999-2000 or later is joined by name to one
of ours whose own first season is 2004 or earlier, and only where the name
resolves to exactly one man on each side. A name that resolves to two is
never merged: the career keeps its own identity and goes into
`player_season_impact_review`.

Measured against the committed people export (2,642 players):

| | careers |
| --- | --- |
| qualified source careers, 1974-2001 | 1,378 |
| still running in 1999-2000 or later | 376 |
| joined onto a player of ours | 317 |
| retired before 2001-02, their own men | 1,061 |
| quarantined for an ambiguous name | 0 |

The 59 careers that reached 2000 and did not join are men who genuinely
retired — Charles Barkley, Chris Mullin, A.C. Green, Otis Thorpe. Every
one was checked against the nearest name in our index and none is a
spelling miss. The 317 joined careers carry 1,787 pre-2002 player-seasons
onto an existing curve.

## 500 minutes, or it is not evidence

Ungated, the 9,736 graded player-seasons of 1974-2001 run from -60.8 to
+61.1, and every extreme of that comes from under 100 minutes. At
`bpm_impact.ELIGIBLE_MINUTES` — the same 500 minutes the board already
ranks on — 7,274 remain, spread 1.73, range -6.0 to +8.5, beside ESPN's
measured spread of 1.97 and maxima of 8 to 9.5.

## The conversion that is a known error

The replay's half-life is in POSSESSIONS and the archive carries MINUTES.
`season_impact.possessions_per_minute` measures the rate in the same run,
on our own measured grades: total exposure over total minutes played,
which comes out near two possessions a minute. A full season is then about
4,900 possessions, so one season replaces about four fifths of a career's
history — the responsiveness a season-granularity rating should have.

**It is a modern rate applied to an old game.** The league played about
107 possessions a game in 1973-74 and about 92 in 1998-99, against roughly
100 today, and no team possession count before 2001-02 is reachable from
here. So an early season's exposure is understated by up to about a
seventh and a late-1990s season overstated by about a tenth. It moves how
fast history is forgotten and **not the grades themselves**; every season
is converted by the same rate, so their ranking is untouched; and the rate
is published in the model config rather than buried.

## What is NOT in this change

**No per-season boards before 2001-02.** A season's payload is built from
its games, its clubs and its team ratings, and there are none before
2001-02 — the publish gate refuses a coverage row carrying no clubs, and
rightly. So "who was the best player in 1985-86" is not a page yet. What
is a page is every one of these men's own: search a name, open him, and
the rating is there with its caveat. The boards would need a season
selector that reaches back past the league's own archive, which is a
change to the site's navigation rather than to this layer.

**No bios.** The archive carries a name, a club code, games and minutes.
Height, draft, birthplace: none of it is here, and none of it is invented.

**`person.first_season` is still the BOX-SCORE archive's span.** Kobe
Bryant's page says his seasons here begin in 2001-02 while his rating
curve begins in 1996-97, because the two statements are about different
archives and the second is the one the rating panel makes.
