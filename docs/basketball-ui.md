# One Elocast, two leagues: the interface contract

Austin's direction, 2026-10-20: the league selector is the main control near
the top, the existing bottom navigation stays, and the current look carries
across sports without a redesign. This file is the contract B05 is built
against, with the places it meets measured data called out, because three of
the elements below have no data behind them yet.

BUILT 2026-10-20, unlinked: `ui/basketball.html` and `ui/ncaambb_app.js`,
behind the B04 publisher gate. Where this file says a thing is not built, read
the note at the end of the section; three of the elements below still have no
data behind them and the page says so rather than inventing it.
The data behind it is in [`basketball-ingestion.md`](basketball-ingestion.md)
and [`basketball-coverage.md`](basketball-coverage.md); the release gates are
in [`basketball-integration.md`](basketball-integration.md).

## 1. The league selector

Directly beneath the Elocast wordmark, above the search field. A compact
segmented control while there are two choices — `College Football` ·
`College Basketball` — replaced by a dropdown or a bottom sheet when NFL and
NBA arrive. In that picker, college basketball is labelled **Men's
Basketball**, because the women's game is a different competition and an
unqualified label would be a claim we are not making.

### The URL rule football parity depends on

A league belongs in the route, so a link carries it. But **every football deep
link published to date must keep opening the same page**, so football is the
default and omits the parameter entirely:

| Route | League |
| --- | --- |
| `#section=rankings&view=top25` | football, unchanged |
| `#league=ncaambb&section=rankings&view=top25` | basketball |

This is the same shape `ui/navigation.js` already uses for a section's first
subview, which is left out of the URL. The slug is `ncaambb`, matching the
identity namespace in `src/ncaambb/identity.py`, so one word means one thing
across the stack.

**Switching leagues keeps the destination** where the destination exists in
both: football Standings → basketball Standings. Where it does not, the switch
lands on that league's Home rather than on an empty panel, and says why in one
line. The last league visited is remembered in `localStorage`; a URL carrying
a league always wins over the remembered one, or a shared link would open
somebody else's sport.

## 2. My teams is per league

Football keeps the BYU football card. Basketball gets its own BYU card with its
own record, rating, ranking and next game. Each card carries a small
`Football` or `Men's Basketball` label.

**Favorites must not be reinterpreted.** `ui/favorites.js` stores football team
slugs under `elocast.favorites.v1`. Basketball gets its own key
(`elocast.favorites.ncaambb.v1`); the existing key stays football's and is
never re-read as anything else. Following BYU football **offers** "Follow BYU
basketball too?" and never acts on its own — one tap must not quietly create a
second subscription.

## 3. Scoreboard controls per league

| Element | College football | College basketball |
| --- | --- | --- |
| Main time selector | `Week 8` | date, with previous/next day |
| Season label | `2026` | `2026-27` |
| Game progress | quarter · clock | half/OT · clock |
| Filters | All · Live · Upcoming · Final | the same |
| Sorting | Featured · Kickoff | Featured · Tipoff |

A compact date strip with **Today** centred, not a weekly selector: a
basketball season is about 6,300 games over five months, so a week is both too
coarse to navigate and too fine to summarise.

The season label comes from `season_label()`, so `2026-27` is ending year
**2027** everywhere — in the label, the route and the database. Nothing infers
a season from the calendar year.

### Two measured facts this table has to absorb

**37% of the 2026-27 schedule has no tip-off time.** 2,247 of 6,006 games
carry `startTimeTbd`. A date strip can place them on a day; a `Tipoff` sort
cannot order them against each other, and rendering an unknown time as
midnight would put them first and read as a real time. They need their own
bucket on the day, after the timed games, labelled as undecided.

The other 3,759 DO have a time, and it is now shown. The payload states the
day in `at` and the instant in `tip`, and the card renders `tip` in the
reader's own timezone. These were one field until the live export was measured
against this page: `at` had only ever carried a bare date, so `timeKnown` was
false for every basketball game in every season and the whole scoreboard said
"Scheduled" where it could have said when. `ui/ncaambb_app.js` is shared with
the NFL, whose export states its instant in `at` instead, so `startInstant`
reads either shape and only a payload with a `tip` gets a clock on its cards.

### The People tab

Enabled by the manifest's `people` section and by nothing else: an export
without one draws the tab, disabled, and says the export carries no player
data yet. That is what every basketball export published before this change
looks like, and a tab that vanished instead would read as a feature that was
removed.

The tab opens on the season's leading scorers by TOTAL points, with the
per-game average beside it. A per-game board two days into a season is a list
of players who have played once.

A player page loads one shard per season — one file of sixteen — which is why
the lines are sharded on the player's own id. The shard is found in the
manifest by file NAME, not by position in the list. A season the page has not
loaded cannot date a game, so the date falls back to an em dash and the line
is still shown: the minutes were played either way. The per-game log is
ordered by DATE and not by game id, because the archive's ids do not run in
date order.

Routes are `#section=people` for the tab and `#section=people&player=<id>`
for a page. Leaving People takes the player out of the URL with it, or a
reader pressing Standings and then Back would land on a player.

### The page's today has to be the export's today

`at` is an EASTERN date (see `EASTERN` in `src/ncaambb/games.py`), so the
page's notion of today has to be one as well. It was the UTC date, which is
the same bug one level up: between midnight UTC and midnight Eastern -- which
is every evening a game is played -- the UTC date is already tomorrow, so an
evening reader opened on the next day's schedule while the games on the strip
were being played.

`app.todayKey(now, zone)` takes an IANA zone and has NO default beyond UTC,
because the right answer is a property of the league's export, not of the
helper: basketball passes `app.NCAAMBB_DAY_ZONE`, and football and the NFL
keep the UTC date their own exports state. A browser that cannot resolve the
zone falls back to the UTC date, which is wrong for part of the evening and
better than no date at all.

The test fixture derives its own dates in Eastern for the same reason.
Deriving them in UTC made the whole suite's scoreboard assertions depend on
the hour it ran.

### A record and a rated game are different counts

The board's `wins`/`losses` count every opponent; `rated_games` counts the
Division I games the rating learned from. A club whose only final was against
a non-Division I opponent is therefore 1-0 with no rated game, which is
ordinary in November. So the record cell asks whether a record exists, not
whether a game was rated, and the note under the table says "no Division I
result yet" rather than "has not played" -- which contradicted the club's own
record on the same row.

**There is no in-game clock for basketball yet.** The B02 archive holds final
scores and period points, not a live half or clock, so `half/OT · clock` has
no source. Until a basketball live feed exists, a basketball game card can
honestly show scheduled, final, or a score with no clock — and must not show a
zeroed clock, which reads as the period expiring.

## 4. The bottom tabs keep their names and change their contents

`Home · Stats · Standings · Teams · People` already works for both, and is the
bar `nav.site-tabs` renders at the foot of a phone screen (it was `#app-tabs`,
football's own, until the four leagues were given one bar on 2026-12-19). Search defaults to the selected league, with the
placeholder naming it ("Search college basketball…").

**A feature appears only in the leagues where it is ready.** Basketball starts
far thinner than football, and that is the rule that makes it honest rather
than broken:

| Tab | Basketball at first release | Football |
| --- | --- | --- |
| Home | schedule, results, My teams | unchanged |
| Standings | team ratings once B03 lands | everything it has now |
| Teams | team pages | plus stadiums, home-field, history |
| People | player pages | players, coaches, awards, recruiting |
| Stats | nothing at first | the full analytical set |

Basketball's Stats eventually carries Player Impact (B08) and Roster Scenarios
(B09). It should carry nothing until one of them is ready; an empty tab is
worse than an absent one.

Basketball has **no coaches, no awards and no recruiting data** — B02 loaded
players only. So basketball's People tab is player pages and nothing else, and
the football tools must not be wired to a basketball league that has no rows
for them.

**A tab is a route** (2026-10-27). It was a button and nothing else, so only
the tab the page opened on could be linked to, reloaded into or reached with
the back button. The hash is the shared one — `#league=ncaambb&section=home`,
with home stating no section, which is exactly what `switchLeague` writes —
and a `hashchange` moves the page. Three rules, each with a test:

- a section this page has no panel for, such as the disabled Stats, leaves
  the tab alone rather than hiding every panel;
- a hash naming another league is not read as a basketball section;
- every other parameter survives a tab press, because the day a reader is
  looking at belongs to them and not to the tab they pressed.

## 5. The game panel design carries over

Team colours, logos, ratings, probabilities and the venue footer translate as
they are. Basketball needs different game-status details and can take denser
cards, because a basketball night holds many more games than a football
Saturday. It does not need a different visual identity.

## 6. No "All sports" feed in the first release

A clear league selector keeps rankings, seasons, favorites and scores
understandable. A combined Following feed can come later, with BYU football,
BYU basketball and the Jazz each carrying an explicit league label.

## Freshness, per league

Each league shows its own freshness, prominently when stale. `feedAgeShort()`
already produces the short form and is silent under ten minutes; the stale
treatment needs to be a badge that cannot be mistaken for a timestamp.

One thing the badge does **not** do: make the data fresher. A football
scoreboard reading "Updated 40h ago" is not a display defect. Measured between
2026-09-27 and 2026-10-10, GitHub created **22 of the 699 cron firings**
`live-scores.yml` asks for — 3.1%. The page has always polled every 60
seconds; publishing is the limit. Making the staleness visible is right and
worth doing, and the fix is still the open `LIVE_FEED_URL` publisher decision
in [`live-score-delivery.md`](live-score-delivery.md). Basketball will inherit
the same ceiling the moment it has a live feed at all.

## What has to exist first

1. **B03** — validated team Elo. Ratings, rankings and win probabilities on
   every screen above depend on it. Basketball has no rating today.
2. **B04** — the export contract and publisher gate. Nothing basketball may be
   published before it, and a production loader must refuse a team sample or an
   unsupported schema rather than render it as national rankings.
3. Then B05 builds this, unlinked, and B06 turns the selector on.

## What was built, and what it does instead

- **The league selector** is the segmented control beneath the wordmark. It is
  built on both pages, but on the football page it is **STAGED OFF**: see the
  section below. The basketball header links back to football either way. It is a link rather than a route, because every
  football deep link published to date must keep opening the same page. It does
  not redirect; the switch logic that keeps a destination across leagues is in
  `switchLeague()` and is tested, and comes into its own when the two leagues
  share one page.
- **My teams** is not in the preview. The favorites layer under it is:
  namespaced storage, no re-reading of football's key, and an offer that never
  acts. The card itself waits for the per-league home screen.
- **The scoreboard** opens on today, clamped into the loaded season: before
  the season starts that is opening night, not the final. It used to open on
  the last date in the payload, which — since the export carries the whole
  published schedule — was the national championship, months away, and the
  strip labelled it "Today" because it marked its own centre rather than the
  real date. Both are fixed, and `dayStrip` now takes today as its own
  argument. It has the date strip, the four filters,
  and the undecided bucket after the timed games. The `Live` filter returns
  nothing, honestly, because there is no basketball live feed: it is kept so
  the control matches football's.
- **No card shows a clock**, and a test asserts no status line anywhere
  contains one. A missing score renders as nothing, never as a zero.
- **Stats is shown disabled** rather than hidden. A tab that vanishes between
  leagues is more confusing than one that says it is not ready yet. **Teams
  and People are disabled on the same grounds**, and for a reason worth
  separating: both are real basketball sections — the league holds the data
  and `switchLeague` is right to carry a reader from football's Teams to
  basketball's — but this page draws only the board and the scoreboard. A tab
  enabled with no panel behind it hid both and left an empty page, which is
  the exact thing disabling Stats was meant to avoid. The page now gates a tab
  on having a panel as well as on the league having the section.
- **Freshness** is a badge that reads `Stale · updated 26h ago` in red, or the
  plain age in green. A stale export is still drawn, because it is the last
  good snapshot.

## The selector is staged off in the first release

Decided 2026-10-21, with Austin ("let's roll"): the basketball side is
finished and tested, but its first export cannot be built, because the
provider's allowance is spent. That allowance turned out to be **monthly**,
measured on 2026-10-27 from the refusal's own body — the seven-day figure the
usage endpoint prints is a reporting window, not the cap (see
[`basketball-refresh.md`](basketball-refresh.md)). A visible league tab with
no data behind it is worse than no tab, so the code lands with the tab absent
and the tab goes on once the archive is exported.

**Since 2026-10-21 the nav itself is live**, with College Football and the
NFL: staging is per league, not per nav. Each entry in `ui/ncaambb_app.js`
carries `launched`, `launchedLeagues(current)` is what every JavaScript
picker draws from, and basketball's flag is `false`. So only basketball's
static `<a>` is parked, not the nav around it.

The gate test that pairs the flag with the files is **one-directional** on
purpose: a league flagged launched with no published export fails, and an
export sitting on disk with the flag still false does not. `cbb-refresh.yml`
can commit an export to main on its own schedule, and a test that failed on
that would redden the test job, which stops the deploy and so stops
*football* publishing. Flipping the flag is a person's job; nothing will
remind them.

Nothing is deleted. Three things are parked, each with a comment saying so:

1. `ui/dashboard_shell.html`, in the `.title-block` header — the
   `<nav class="leagues" id="league-selector">` markup, inside an HTML
   comment.
2. `ui/dashboard_shell.html`, at the end of the inline script — the
   `rememberLeagueChoice()` listener, commented out line by line. It must not
   redirect when it returns: a football link has to open football even for a
   reader whose last visit was basketball, or a shared link opens somebody
   else's sport and the installed app's start URL moves on its own.
3. The `#league-selector a` CSS stays **live**, styling nothing. It is
   addressed by id deliberately, to beat the shell's global
   `:root a:any-link:not(.active):not(.action-button)` rule at (0,3,1); that
   specificity trap was the part that was hard to get right, and deleting the
   rule would mean rediscovering it.

`ui/basketball.html` is unchanged and still complete. It is simply not linked
from anywhere, exactly as it was at the end of B05.

**Turning it on** is: uncomment (1) and (2), then invert the tests under
`--- what the page must not do ---` in `tests/basketball_preview.test.cjs`,
which name the parked blocks. The tests fail loudly if a parked block is
deleted rather than re-added, so there is no silent way to lose this.

### Turning the nav on is not all-or-nothing

Revised 2026-10-21, once the NFL landed its own export and Austin agreed to
turn the selector on with it. The nav is shared, so the rule that matters is
per league rather than per nav: **re-add the nav with the leagues that have an
export, and leave the others parked.** A league listed there with nothing
behind it is the single thing this staging exists to prevent.

The tests were narrowed to match, and they now pass whether the nav is off or
on, failing only if the *basketball* entry goes live before `ui/data/ncaambb`
is published, if it is deleted rather than parked, or if the remembered-league
key drifts from the one `ui/ncaambb_app.js` uses. That is deliberate: a guard
that blocks another league's release gets deleted by whoever is trying to
ship, and then protects nothing.

## A Teams tab, built before the data arrives (2026-10-29)

Austin: *"Let's finish the NFL then move to NCAAM."* NCAAM's data is blocked
until the month turns — the provider's call quota is monthly and was
exhausted on 27 October, and there is no cached copy in the repository — so
the first export cannot be built before `cbb-refresh.yml`'s cron fires on
1 November. What is *not* blocked is the page behind it: this page drew Home
and Standings, and showed Stats, Teams and People disabled.

**Teams needs no new data.** The export contract already carries every team
and every game of a season, so a club directory and a club's own page are
built from the payload the board is built from. Only People and Stats still
wait on something.

- **The directory** lists every Division I club by conference, ordered by
  rating inside a conference rather than alphabetically: the board is the
  one ordering this site has, and a second ordering is two answers to one
  question. 360 clubs across 12 conferences render without overflow at
  430px and at 1400px.
- **A club is a route**: `#league=ncaambb&section=teams&team=18`, carrying
  the provider's id and not the whole `ncaambb:cbbd:team:18` key, resolved
  against the season's own board. The club is read from the URL and nowhere
  else, so a link and the back button cannot disagree; pressing another tab
  takes the club out of the URL with it.
- **A neutral-site game is neither home nor away.** The row says `N`, not
  `vs`: the provider lists one club as home, and honouring that would put a
  Final Four in a club's home record.
- **A level score is reported without a verdict.** Basketball plays overtime
  until somebody wins, so a game the feed reports as level is bad data. The
  score is shown; `W`/`L` is not invented. A 2,400-game fixture produced two
  such rows, which is how this was noticed.

**A season is ordered by date**, and the tip-off decides only within a day.
The first version borrowed the scoreboard's comparator, which orders ONE day
and rightly puts an undecided tip-off at the end of it; over a season that
put a November game still to be scheduled after a December game with a time.
Codex caught it. A game with no date at all goes last rather than sorting as
the earliest game of the season.

The club header's record is the **board's**, not the schedule's. Two numbers
for one thing on one screen is a bug report waiting to be filed, and the
board's is the one the ratings were built from.

## The header search box finds clubs (2026-10-29)

Austin: *"I'm simply improvement hungry."* The audit that followed found a
dead control: the header's search box took typing and did nothing at all.
The football shell's search works and the NFL page's searches players; this
page's was decoration, on the one league about to go live.

A box that does nothing is worse than no box, because a reader cannot tell a
control that found nothing from one that was never wired.

It finds **clubs**, and takes the reader to the Teams tab rather than growing
a second box inside it — the pattern `ui/nfl.html` already uses for players.
The matching lives in `ncaambb_app.js` as `normalizeName` and `searchTeams`,
the same tiered rule the NFL side uses, because one house convention for
matching a name beats a third one per league:

- a club is searched by **every name the export gives it** — display name,
  school and abbreviation — since a reader types `UNC` as readily as
  `North Carolina`;
- a name that **starts** with the query beats one where any **word** does,
  which beats one that merely **contains** it. Inside a tier the better-rated
  club comes first. So `mia` offers Miami before Central Miami Tech, even
  when Central Miami Tech is rated higher;
- accents and punctuation are folded, so `st johns` finds St. John's and
  `hawaii` finds Hawai'i;
- an **empty query finds nothing**, which needs its own guard: every name
  contains the empty string, so without it a cleared box would report that
  all 365 clubs match.

Typing writes the route with `writeTeam(null)` rather than `writeTab`.
Pressing the Teams *tab* keeps the club in the URL, which is right for a tab
and wrong here: the first version left `team=1` on an address showing search
results, the page and the URL saying different things. A test caught it.

A club opened from a search offers *← Search results* rather than
*← All teams*: a reader who searched should not be handed the whole
directory they never asked for.
