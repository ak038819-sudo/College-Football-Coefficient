# College basketball gets a play-by-play archive

Built 2026-12-06, after Austin chose to start with basketball on the question
of owning our own feed (see `docs/espn-feed-probe.md` for the measurement
behind that choice).

## Why basketball, and why this

The basketball database has games, box scores and rosters and **not one
play**. CBBD, which everything else there is built from, publishes no
play-by-play, so there has never been a possession, a shot or a shooter in it.
ESPN publishes all of it on a public endpoint, and the probe measured that a
basketball play there carries both the athlete who made it and the coordinate
it was taken from, back to 2006.

(The earlier story that this league was blocked by a CBBD entitlement problem
is out of date: the cache was refreshed 2026-12-05, `cbb-refresh` runs green
nightly, and the league is launched. The gap is the play data, not access.)

## The join is the provider's own id

CBBD sends `sourceId` on every game and that value **is** ESPN's event id:
game 209753 is event 401817527. Loaded from the committed cache, **all 6,072
games of the 2026-27 season carry one**, and all 365 Division I teams already
carry an ESPN team id in `team.logo_id` — the same key
`src/institution_identity.py` joins football to basketball on. So a play
reaches our own game, and a side reaches our own team, by ids the providers
themselves published. Nothing is matched on a name or a date.

## What the first real runs measured

Runs 47665168271 and 47665452557, 60 finished games of the 2026-27 season:

| | |
| --- | --- |
| games collected | 60 of 60 |
| plays | 30,893 (515 a game) |
| plays naming a player | 28,843 (93.4%) |
| shots with a location | 9,859 of 9,862 |
| plays with any location | 30,880 of 30,893 |
| scoring plays | 4,901 |
| fetched | 26.0 MB of summaries |
| **kept** | **0.32 MB gzipped, 81x smaller** |

At 5.2 KB a game that is about **32 MB** a season, so the thirteen seasons
this archive holds (2015-2027) came to **415 MB** and reaching back to 2006
where ESPN's play-by-play starts to about **703 MB** — against roughly 539 MB
of headroom under the 1 GB Pages cap. **Storing every play does not fit.**

**That corrected a figure this document first carried.** The first projection
said 80 MB, because it multiplied by 654 games a season — the number ESPN's
own season event list returns for men's college basketball. That endpoint is
not a census of the league: our archive has about 6,000 games for the same
season, nine times as many. The projection now counts the games season by
season out of the archive itself, which is what this layer would actually
collect. Found by Codex on PR #275.

## Austin's call: only the plays a measure reads

Asked whether to carry fewer seasons, to store only what a measure reads, or
to keep the archive outside the published repository, Austin chose the second
on 2026-12-07. A play is stored when it **scored or was a shot**.

Run 47930656437 re-measured the same 60 games under that rule:

| | every play | shots and scores |
| --- | --- | --- |
| plays stored | 30,893 | **9,862** (164 a game) |
| naming a player | 93.4% | 99.96% |
| kept, gzipped | 0.32 MB | **0.13 MB** |
| a game | 5.2 KB | **2.1 KB** |
| the 13 seasons we hold | 415 MB | **172 MB** |
| back to 2006 | 703 MB | **292 MB** |

So **the whole 2006-onward archive now fits** inside the ~539 MB of headroom,
with room left for the other three leagues to be considered on their own
merits.

68.1% of the feed goes. What goes, by kind, over those 60 games:

| dropped kind | plays | | dropped kind | plays |
| --- | --- | --- | --- | --- |
| Substitution | 9,704 | | Dead Ball Rebound | 466 |
| Defensive Rebound | 3,041 | | Block Shot | 433 |
| PersonalFoul | 2,234 | | ShortTimeOut | 232 |
| Lost Ball Turnover | 1,615 | | Jumpball | 180 |
| Offensive Rebound | 1,452 | | End Period | 120 |
| Steal | 924 | | End Game | 60 |
| OfficialTVTimeOut | 487 | | the rest | 83 |

**What the drop does not cost is the possession estimate.** It is built from
field-goal attempts, free-throw attempts, turnovers and offensive rebounds,
and this archive already holds team and player box scores for every one of
these games — so the two inputs the rule drops are still counted there. What
is lost is *when in the game* a rebound or a turnover happened, not that it
happened. Anything that needs that has to refetch the season, which is the
cost of this choice and was named on the card.

Three things about how the rule is applied are deliberate:

* **Every play is still reduced**, and only then filtered. A feed that changes
  the shape of its rebounds has still changed, and still stops the run.
* **The report tallies what went by play kind**, as above, because a saving
  given only as a percentage says nothing about what the archive can no
  longer answer.
* **Each stored file records the rule it was written under.** A narrowed
  archive that does not say it is narrowed reads, years later, as a season
  where nobody fouled.

`--keep everything` still collects the lot, so this choice can be measured
again rather than argued about.

## What is stored, and what is thrown away

One positional row a *stored* play (`game_play`, schema 6): sequence, period,
the clock in seconds remaining, the side, the athletes named, the kind of play
with its name, whether it scored and for how much, the score after it, and the
shot coordinate. Which plays are stored is the rule above.

The raw summary is **never stored**. ESPN's prose description of a play is
dropped too: it is their editorial copy, it is the bulkiest field in the feed,
and nothing computed here reads it. A test asserts it does not reach the
stored rows.

## The rules this layer holds itself to

* **The contract fails loudly.** These endpoints are undocumented and
  unversioned. A play missing a field this reduces stops the game rather than
  writing nulls; a FINAL game carrying no plays is a gap in the feed, never
  silently a game without possessions; and a field the feed has never sent
  before is reported in the run's own summary.
* **A fault is never a gap.** A game that could not be collected is counted,
  named, and the run exits non-zero. A season silently 90% collected is a lie
  about an archive.
* **And a gap is never a fault either.** A game ESPN calls final and
  publishes no plays for is not a failure of ours, and no retry recovers it:
  measured over the whole of 2025-26 (run 48335525693), **25 of 6,300 games,
  0.4%**. Counting each one as a fault made a complete season collection exit
  red over four tenths of a percent, which teaches a reader that red means
  nothing. Those games raise `espn_source.NoPlaysPublished`, are counted and
  named in their own block of the report, and the run stays green with a
  warning. Only a share above `espn_plays.TOLERATED_GAP_SHARE` (2.5%, one in
  forty -- twenty times what the feed does on a normal day) fails the run,
  because that is a feed that has stopped publishing plays rather than a
  handful of missing games.
* **And the share is measured against the archive, not the worklist.** A gap
  game never gets a file or a database row, so it is pending again on every
  later run while the games around it are skipped. Measured against what a
  run had left to do, a season collected once at a tolerated 0.4% comes back
  as **100% gaps** the second time and goes red -- the exact false alarm this
  rule exists to remove. The denominator is `games_accounted`, the games
  already held plus the games attempted, and the report says so in words.
* **Resumable and idempotent.** A game that already holds plays is skipped,
  re-collecting one overwrites its own rows, and a month already on disk is
  extended rather than replaced.
* **An unresolved side stays visible.** A play by an opponent this database
  does not carry keeps its ESPN id with a NULL team key, because dropping it
  would quietly delete every play of a game against a non-Division-I side.
* **A missing clock is NULL, never 0:00.** Three separate bugs in this project
  came from coercing an absent number.

## What this one got wrong, and the fix

The first run reported that **100% of plays carried a shot coordinate** —
free throws, substitutions and the end of a period included. ESPN does send a
placeholder far off the court for a play with no location, so a coordinate is
now kept only where it is plausible and the placeholders are counted
separately. Measured after the fix: the placeholder appears on **13 of 30,893
plays**, so the feed really does locate nearly everything, and the first run's
number was broadly right for the wrong reason. The share is now reported
against the shots, where it means something.

## A note on ESPN's season event list

The probe used `sports.core.api.espn.com/.../seasons/<y>/types/2/events` to
enumerate a season, and for men's college basketball it returns about 700
events for a season our own archive holds 6,000 games of. Whatever that list
is, it is not the league. Nothing here reads it — games come from our archive
— but the basketball game counts in `docs/espn-feed-probe.md` are built on it
and are low by roughly a factor of nine for that reason.

## What is deliberately NOT done yet

Nothing is published to `ui/data`, and the reduced files are **not committed**:
they are uploaded as an artifact and their size is reported. Putting ESPN's
rows in a public repository is redistribution, which is the open question in
`docs/espn-feed-probe.md` and Austin's to answer. The layer computes and
stores; whether any of it ships is a separate decision.
