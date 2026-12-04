# Historical NBA data: acquisition, audit, and what comes after

Milestone A of the historical NBA expansion. The objective of this stage is
to establish **what the dataset actually contains**, not what we hope it
contains, and to do it without touching anything in production.

Source: [Wyatt Walsh's NBA database on Kaggle][source], slug
`wyattowalsh/basketball`.

[source]: https://www.kaggle.com/datasets/wyattowalsh/basketball

## What runs, and where

| piece | what it does |
| --- | --- |
| `.github/workflows/nba-historical-audit.yml` | the only entry point; manual dispatch |
| `src/nba/historical_source.py` | credential, download, SHA-256 manifest |
| `src/nba/historical_audit.py` | schema audit, role discovery, coverage matrix |
| `tests/test_nba_historical_source.py` | credential shapes, redaction, inventory |
| `tests/test_nba_historical_audit.py` | season conventions, roles, null-vs-zero |

It runs in Actions rather than here because the cloud container has no
Kaggle credential: the token lives only as the repository secret `KAGGLE`.

```
gh workflow run nba-historical-audit.yml
gh workflow run nba-historical-audit.yml -f credentials_only=true   # auth only
```

The reports come back as the `nba-historical-audit` artifact and are also
printed into the run summary, because the artifact store is not reachable
from everywhere this gets read from.

## The credential

Kaggle has **two** schemes, and its client prefers the newer one. Read in
`kagglesdk/kaggle_env.py` and `kaggle/api/kaggle_api_extended.py` of
`kaggle==2.2.5` rather than from memory:

| scheme | what it is | sent as | where the client looks |
| --- | --- | --- | --- |
| access token | one opaque string, no username | `Authorization: Bearer` | `KAGGLE_API_TOKEN`, `~/.kaggle/access_token` |
| legacy API key | `{"username": …, "key": …}` | basic auth | `KAGGLE_USERNAME`/`KAGGLE_KEY`, `~/.kaggle/kaggle.json` |

`authenticate()` tries the access token first and falls back to the legacy
key, so the two are not interchangeable: an access token written into a
`kaggle.json` makes the client attempt basic auth with a username of
`None`.

`read_credentials` accepts an access token (bare or as a `{"access_token":
…}` object), the legacy object, that object base64-encoded, and
`username:key`, working out which without ever echoing the value. It
refuses only what no token could be — under 16 characters, or containing
whitespace.

**The first real run failed here**, on 2026-12-03: the first version of
this module refused a single opaque string on the reasoning that Kaggle's
API needs a username. That is true of the legacy scheme only. The lesson is
the ordinary one — a provider's auth is a thing to read the client for, not
to reason about.

The only thing any log says about the secret is its shape and which scheme
it is, and `redact()` filters the credential out of subprocess output
before it is shown, rather than trusting the subprocess to keep quiet.

Two download routes are tried in order — Kaggle's own client, then the HTTP
API with the same `Authorization` header — because that client's credential
conventions have moved and a dead client should not stop an audit. The
manifest records which route worked.

## What the audit will not do

- **It never writes.** Every dataset database is opened `mode=ro`, and the
  last step of the workflow fails the run if any tracked file under `db/`,
  `ui/`, `sql/`, `config/`, `src/` or `data/` changed.
- **It never commits the dataset.** `data/raw/nba/kaggle/` is gitignored.
  Two gigabytes of someone else's data, under a licence nobody has reviewed
  yet, is a redistribution whether or not it was meant as one.
- **It assumes no table names.** Tables are found and then scored against
  column-name signatures (`ROLE_SIGNATURES`), and the report says which
  table was taken for which role, on what evidence, and what the runners-up
  were. A role nothing fits is reported as absent.
- **It never infers player coverage from team coverage.** A season can have
  every game and no box scores. `player_game_coverage` counts the games the
  player rows actually cover.

## Null is not zero

The rule the whole matrix rests on, because getting it wrong would quietly
libel an era:

| situation | reported as |
| --- | --- |
| the table that would hold it does not exist | **NULL** (blank cell) |
| the table exists and holds nothing for this season | **0** |
| the statistic exists on the rows but is never filled in | **0.0** rate |

So 1951-52 has a real `points_coverage` of 1.0 and a real
`steals_coverage` of 0.0 — steals were not recorded then — and that season
is **not** penalised for the use cases that do not need steals. A dataset
with no play-by-play table at all gets a blank, not a zero.

## Season labels are a convention, not a number

`normalize_season` reads all three spellings and reports which it found, so
the mapping can be checked rather than believed:

| raw | means | convention reported |
| --- | --- | --- |
| `22003` | 2003-04 regular season | `league season_id` |
| `42003` | 2003-04 postseason | `league season_id` |
| `2003-04`, `1999-00` | the season | `span` |
| `2003` | the season starting in 2003 | `start year` |

Every season is keyed by its **ending year**, matching the rest of this
archive, and the pre-season and the All-Star game are counted apart from
the season rather than into it.

## Coverage tiers

`TIER_RULES` holds the thresholds in one place, because a tier is a
judgement and a judgement inside an `if` is a judgement nobody can review.
Tiers are assigned **per use case**, so a season can be Tier A for team Elo
and unavailable for impact at the same time:

| use case | needs |
| --- | --- |
| `team_elo` | game results with scores and dates |
| `player_profiles` | box scores covering the season's games |
| `leaderboards` | box scores with minutes, rebounds and assists |
| `player_impact` | possession-level or plus/minus evidence (best of the two) |

A: ≥ 0.99/0.95/0.90 of the metrics the use case names, all present.
B: above the lower threshold. C: present but thin. Unavailable: nothing
defensible.

## Licensing

The audit records the licence **as Kaggle states it** and lists what is
still open: upstream provenance, attribution, whether the raw files may be
redistributed, whether derived statistics may be published. Until that is
reviewed, the position is the conservative one — the raw files stay out of
git and nothing derived from this dataset is published.

## What the historical team Elo actually does

The audit found that the one thing this dataset genuinely unlocks is team
ratings: 37,214 games from 1946-47 to 2000-01, every one with both clubs,
both scores and a date, and no player box score anywhere in the set.

Three things about it are worth having written down.

**The games are committed, the dataset is not.** `data/nba/historical/`
holds a 368 KB gzipped CSV of the extract and a `source.json` saying which
dataset version it came from. The 4.66 GB download happens once, in
`.github/workflows/nba-historical-extract.yml`; nothing else ever needs a
Kaggle key.

**The pre-2002 Charlotte games go where the NBA credits them.** Austin
ruled on 2026-12-03: provider club 1610612766 resolves to today's
Charlotte Hornets (ESPN team 30), not to the Pelicans who actually played
those seasons before moving in 2002. The cost is visible and intended —
the Pelicans' rating here begins in 2002-03, and the Hornets' begins in
1988-89 with a gap before their 2004-05 expansion season. One constant,
`CHARLOTTE_BEFORE_2002`, is the whole of it.

**Which franchise played a historical game is a written-down table**, not
a name match. `src/nba/historical_identity.py` carries all 29 surviving
franchises and the 15 clubs that folded. Two clubs in this archive are
both spelled "Baltimore Bullets" and two "Denver Nuggets", so a name join
would merge a club that folded in 1954 with one founded in 1963. A club
the crosswalk has never seen stops the ingest; it is not a row to drop.

**The history is off by default, and that is a measurement, not caution.**
Elo carries a rating from one season into the next, so 54 preceding
seasons change every modern rating already published.
`scripts/measure_nba_history_effect.py` replays the committed model with
and without them. Measured on a real runner, 2026-12-03: Brier 0.21197
with the history against 0.21206 without it over the 32,501 modern games,
and the clubs move 11.3 Elo on average at the end of 2002, 0.0 by 2027.
The history is worth having for its own sake; it is not a way to improve
the modern numbers.

### What the source does not hold

1960-61 is absent entirely, and 1961-62, 1966-67, 1970-71, 1975-76 and
1976-77 carry their playoffs and no regular season. The page says so on
those seasons rather than leaving a reader to wonder why every record
reads 0-0. Nothing is invented to fill them.

### How a pre-2002 season is gated

The league had 8 clubs in 1955 and 23 in 1985, so the fixed-size check
that guards the modern seasons cannot apply. The gate's
`check_historical_season` instead checks each historical season against
the committed extract it was built from, as an equality in both directions: a
floor would pass an export that had quietly lost half of 1949. The page's
own gate has no extract to read, so it checks what it still can — that a
season rates as many clubs as it carries.

## What is deliberately not here yet

Milestone A stops at measurement. Still to come, each gated on the audit
saying it is possible:

- **Identity crosswalk** (Milestone B). Our `person` / `person_alias` stay
  canonical; the crosswalk maps Kaggle player ids to `person_key` with a
  match method and a confidence, and ambiguous matches are quarantined
  rather than merged. Awards resolution is rerun afterwards to measure how
  many of the 4,820 currently unresolved award rows find a person.
- **Staging ingest** into `data/staging/nba_historical.db`, idempotent and
  source-aware, with a conflict report before anything is promoted.
- **Leaderboards, GM norms and the EAN backtest** (Milestone C), which
  build on PR #215 rather than competing with it.

Nothing in those stages certifies a title. See also
[`nba-player-elo-handoff.md`](nba-player-elo-handoff.md) for what the
existing impact layer can and cannot say about historical eras.
