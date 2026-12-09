# Could Elocast own its own play-by-play feed?

Measured on 2026-12-06 from a GitHub Actions runner, in four runs of
`.github/workflows/espn-feed-probe.yml`, the last of them 47647191416:
**467 HTTP attempts, every one answered 200**, 126 MB transferred, median
0.061 s. Attempts, not calls — the first three runs logged only the
outcome a call ended on, so a 429 a retry rode out would have been
reported as a 200 (Codex found it on PR #274). Nothing was kept: the
probe records counts, key names, ids, status codes and durations.

The question Austin asked is whether we can stop depending on other
people's sports APIs. The short answer is that ESPN's own public JSON
would give us more than any provider we have paid for or been refused by,
and that the obstacle is not technical.

## What answers, and how fast

Two undocumented families, both reachable from a runner (and from
nowhere in the cloud container, whose proxy refuses every espn.com host):

| endpoint | what it gives |
| --- | --- |
| `site.api.espn.com/apis/site/v2/sports/<sport>/<league>/scoreboard?dates=YYYYMMDD` | a day's events; already the source of our NBA live board |
| `site.api.espn.com/.../summary?event=<id>` | ONE game: plays, drives, both box scores, win probability, odds, officials, attendance |
| `sports.core.api.espn.com/v2/sports/<sport>/leagues/<league>/seasons/<y>/types/2/events?limit=1000` | every event id of a season — the enumeration a backfill needs |

**No rate limiting was observed.** 25 unpaused requests per league went
through at 10-15 per second with no 429 and no slowdown; the median
response was 0.05-0.07 s. Every attempt of every run is logged, retries
included, and not one was a 429. That is not a promise — it is an undocumented free endpoint and
the ceiling can appear at any time — but the design does not have to be
built around a quota, which is exactly what CBBD and Kaggle forced on us.

## How far back each feed goes

The season a feed becomes complete, measured by sampling three games a
season across 23 seasons back to 1980 (a season counts only when EVERY
sampled game carried the section):

| league | play-by-play | player box score | win probability | plays name the player | median summary |
| --- | --- | --- | --- | --- | --- |
| NFL | **2001** | 2000 | 2016 | no | 441 KB |
| NBA | **2003** | **1995** | 2018 | **yes** | 309 KB |
| College football | **2005** | 2004 | 2018 | no | 376 KB |
| Men's college basketball | **2006** | 2002 | 2020 | **yes** | 246 KB |

Before those seasons the summary is a result and a line score, about
60-100 KB, and that holds all the way back: 1980 college football
answers with a score and nothing else. Below the floor the feed thins out
rather than stopping — college football 2001-2004 and basketball 2008-2014
each had a sampled game with no plays, so a backfill has to verify every
game rather than trust the season.

Two gaps worth naming: ESPN's season event list is **empty for men's
college basketball before 2002** and for the **NBA in 1990** (1995 and
1980 both answer). An empty list is a gap to confirm, never evidence that
no games were played.

## The finding that decides what we could build

A basketball play carries `participants[].athlete` and a `coordinate`.
That is per-player, per-shot, located event data for both basketball
leagues back to 2003 and 2006 — the input for the proprietary player
measures we have been estimating from other people's season aggregates.

A football play carries no athlete at all. Its fields are
`start`/`end` (down, distance, yard line), `statYardage`, `isPenalty`,
`isTurnover`, `scoringType`, `teamParticipants`, `text`, `clock` and
scores. So for the NFL and college football the feed supports everything
situational — drive quality, expected points, win probability, fourth-down
decisions, our own success-rate measures — and attributes nothing to a
person except through the box score (which does carry athlete ids) or by
parsing the play text.

## How the ids join to what we already have

Nothing has to be matched on a name:

* **College football — free.** `ui/data/games/<season>.js` is already
  keyed on the ESPN event id (our provider's game id IS ESPN's, in every
  era: `222340258` in 2002, `401856766` in 2026). 41 of 69 sampled games
  were in our export under the same id and 12 more matched on date and
  sides; the rest are seasons or divisions our export does not cover.
  The team join is the ESPN id in `data/reference/team_identities.json`:
  125 of 138 sides matched, and the 13 that did not are non-FBS clubs the
  139-team identity file does not carry.
* **NBA — free and exact.** 50 of 51 sampled games were already stored as
  `nba:espn:game:<id>`, and 132 of 132 team sides matched. The one miss
  is a 2026 game ESPN lists that our nightly archive has not reached.
* **Men's college basketball — team join free.** 102 of 102 sides matched
  through the ESPN id CBBD embeds in its logo URLs, which
  `src/institution_identity.py` already relies on. Game ids are CBBD's,
  so a game join needs date and sides.
* **NFL — needs five lines of mapping.** No ESPN id is committed, so the
  join is the club code, and ESPN and nflverse disagree on five:
  `LAR`, `STL`, `OAK`, `SD`, `WSH`. 116 of 138 sides matched; the misses
  are those five spellings and relocations.

## What a backfill would cost

From the measured median summary size and the measured events per season,
regular season only, from each league's floor to 2026:

| league | seasons | games | raw JSON |
| --- | --- | --- | --- |
| College football | 2005-2026 | ~19,600 | ~8.6 GB |
| NBA | 2003-2026 | ~28,900 | ~9.7 GB |
| Men's college basketball | 2006-2026 | ~13,700 | ~3.8 GB |
| NFL | 2001-2026 | ~6,700 | ~3.1 GB |
| **total** | | **~69,000** | **~25 GB** |

Add roughly 5% for postseason and preseason, which the probe did not
enumerate (it asked season type 2 only). The season event list pages at
1,000 events, so an NBA season takes two requests to enumerate — the
collector has to follow every page or it silently works on the first
four fifths of a season.

25 GB is the number that shapes the design. Pages already publishes
461 MB against a 1 GB cap and `.git` is 429 MB of it, so **raw ESPN JSON
can never enter the repository.** It is fetched, reduced, and dropped.

## The collector, if Austin wants it

Four pieces, each the pattern this repository already runs:

1. **Nightly collector** (`.github/workflows/espn-collect.yml`, one job
   per league): enumerate yesterday's finished games from the scoreboard,
   fetch each summary, reduce it to our own rows, write them into
   `db/*.db`, commit the reduced data. Raw JSON stays in the runner's
   temp directory and dies with the job. A day is 10-300 games, which is
   minutes.
2. **Resumable backfill** (`espn-backfill.yml`), the shape
   `backfill-players.yml` already has: one dispatch per league-season,
   one commit per season, state carried in the committed data rather than
   in an artifact chain. ~69,000 requests at the polite 2.5/s is about
   eight hours of requests, so it must be per-season, never one job —
   and every fetch guarded with `if ! ...; then exit 1; fi`, because
   `set -e` does not stop an Actions shell loop.
3. **A reduction per sport, not per league.** Football gives
   drive/play/field-state rows; basketball gives play rows with an
   athlete and a coordinate. Two reducers, four leagues.
4. **Schema checks that fail loudly.** The endpoints are undocumented and
   unversioned. The collector should refuse a summary whose play objects
   have lost a field it reduces, and open a `pipeline-alert` issue the way
   `scripts/alert_pipeline_state.py` already does, rather than write a
   column of nulls. The probe itself is the detector: run it monthly and
   it reports the key names of a play object.

## The part that is Austin's call, not a technical question

ESPN's terms of use prohibit automated collection of their data and its
redistribution. This is the same wall that stopped headshots
(`cfb-headshot-sources`) and shaped the awards archive. The risk is not
uniform:

* **Computing our own ratings from it** and publishing the ratings is the
  lower-profile use. The numbers on the site would be ours; ESPN's rows
  would exist only inside the pipeline. This is what the existing awards
  and logo work already does.
* **Republishing their play-by-play as static JSON on the site** —
  "our own API" in the literal sense — is redistribution of their content
  at scale, and it is public and greppable. That is the exposure.
* **Volume is visible.** 69,000 requests from a GitHub runner range is not
  hidden, whatever the headers say.

A middle path exists and is worth naming: publish only what is derived —
drive outcomes, win-probability curves, our own per-player measures — and
keep the raw play text and the raw box rows inside the pipeline, never in
`ui/data/`. That gets the independence Austin asked for while publishing
our work rather than theirs.

## What the probe itself got wrong, and what that says

Four things, each found and fixed before this was finished, and each now
held by a test (six mutations of the three Codex found are each caught):

* It counted only a top-level `plays` array, and reported that ESPN has
  no play-by-play for either football league over eighteen seasons.
  Football keeps its plays under `drives.previous[].plays`.
* It logged only the outcome a call ended on, so a retried 429 would have
  been reported as a 200 and the headline above would have been unearned.
* It read page one of a season's event list and claimed a season-wide
  sample; an NBA season is 1,239 events against a 1,000-event page.
* It would accept one answered game out of three as a coverage floor.

The lesson is the one this project keeps relearning: a measurement's
first result is a claim about the measuring tool. Three of these four
would have made the report read BETTER than the truth.

Nothing has been collected. This probe measured, and stops here.
