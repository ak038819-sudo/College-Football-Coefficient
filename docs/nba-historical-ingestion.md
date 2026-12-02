# Historical NBA acquisition and audit — Milestone A

This PR adds a manual, research-only audit of `wyattowalsh/basketball`.
It does not ingest into `db/nba.db`, change player identities, change Elo,
publish historical statistics, or certify GM/EAN titles. Milestones B and C
remain gated on actual source inspection and review.

## Repository inspection

Inspected main commit `c65a309400839ec8eecbd77f1eabfd3964b7abc2`.
NBA schema version: **6**. Canonical tables include `person`, `person_alias`,
`person_game`, `person_season`, `person_award`, `person_award_unresolved`.
Player keys/URLs use `nba:espn:player:<id>`. `person_alias` currently links
canonical person rows, not arbitrary external identifiers. A persistent
Kaggle/NBA Stats crosswalk therefore needs a separate migration in Milestone B.
Numerically equal ESPN and NBA Stats IDs are not shared identifiers.
Elocast seasons use the ending year; NBA Stats five-digit season IDs and
`YYYY-YY` labels use the starting year. Bare year fields stay unresolved.
The existing franchise helper knows only 30 current ESPN franchises; it must
not be used to reject defunct historical teams or map by name.

PR #215 (`research/ean-v03-scoring`) was open, draft and unmerged at inspection.
Its evaluator remains separate; this change neither copies nor replaces it.
Its 95/95/98/80 gates and 70% participation proposal remain research-only.

The awards module documents 10,660 source records / 5,839 resolved / 830
players / 4,820 missing / one ambiguous. **These were not independently
reproduced here.** Reproduce them using a separately rebuilt canonical archive
and the pinned awards source before interpreting improvements after staging.
Never use `store.connect()` to inspect a production database: it migrates.

## Run

Workflow: `.github/workflows/nba-historical-audit.yml` (manual only).
Requires repository secret `KAGGLE`, read-only repository checkout, and Python
3.12. No secrets are accepted as command arguments or printed. Modern tokens
map to `KAGGLE_API_TOKEN`; complete legacy kaggle.json contents map only inside
the child process to `KAGGLE_USERNAME` and `KAGGLE_KEY`. A legacy key alone
cannot supply its missing username. Errors deliberately suppress SDK output.
The current upstream Kaggle CLI supports `owner/dataset/version` as the
versioned download identifier. The installed client version is recorded.

```sh
gh workflow run nba-historical-audit.yml \
  --repo ak038819-sudo/College-Football-Coefficient \
  --ref research/nba-historical-audit
gh run list --repo ak038819-sudo/College-Football-Coefficient \
  --workflow nba-historical-audit.yml --branch research/nba-historical-audit
```

GitHub may require a new dispatch workflow to exist on the default branch
before it can be selected. Do not merge this PR solely to bypass that gate
without approval. A separately prepared `research/nba-historical-audit-runner`
branch uses the **already registered** `nba-refresh.yml` filename with the
complete audit-only workflow, read-only permissions, no schedule, no publish
step and no production loaders. It is an execution bridge, not a PR for merge:

```sh
gh workflow run nba-refresh.yml \
  --repo ak038819-sudo/College-Football-Coefficient \
  --ref research/nba-historical-audit-runner
gh run list --repo ak038819-sudo/College-Football-Coefficient \
  --workflow nba-refresh.yml --branch research/nba-historical-audit-runner
# Substitute the returned run ID:
gh run watch RUN_ID --repo ak038819-sudo/College-Football-Coefficient
gh run download RUN_ID --repo ak038819-sudo/College-Football-Coefficient \
  --dir reports/nba_historical/downloaded
```

**Use the runner branch exactly; do not dispatch the production refresh on
main for this audit.** Existing main workflows and production exports are
unchanged. Retain the audit run's SHA and artifact URL before removing the
execution bridge.

Local commands (only when authenticated locally; never copy repository secrets
into a shell command or chat):

```sh
python -m pip install --upgrade kaggle -r requirements-dev.txt
python -m pytest -q tests/test_nba*.py
python -m src.nba.historical_source
python -m src.nba.historical_audit
```

Acquisition requires an empty raw folder and pins the download to the version
returned by Kaggle metadata. It records timestamp, version, client, file sizes
and SHA-256 hashes. Authentication/download failure produces a sanitized status
artifact. API schema drift without a version stops acquisition rather than
pretending an unpinned download is reproducible.

## Output contract

Artifacts only: `dataset_manifest.json`, `schema_audit.json`,
`coverage_by_season.csv`, `historical_audit.md`, `run_environment.json`.
Raw files, generated reports and staging databases are gitignored. Only reports
are uploaded; no raw dataset is redistributed through Actions artifacts.

SQLite is opened with URI `mode=ro` plus `query_only`. CSV, flat JSON arrays and
JSONL records are streamed into disposable scratch SQLite (JSON arrays are
parsed in memory). All rows are scanned, without sampling. Every file is
inventoried and hashed. Unsupported formats and nested JSON are explicit
issues, never silently treated as absent data; they require an adapter after
inspection. A partial audit is not Milestone A acceptance.

Per table: actual columns, declared and observed storage types, row count,
exact full-row duplicates, observed unique IDs, declared keys, verified
candidate uniqueness, name-based foreign-key candidates, raw date/season ranges,
normalized seasons, null rates globally and by season/scope/league. Foreign-key
candidates are hypotheses, not verified joins. Date ranges retain source text
and require format review. SQLite table sizes cannot be assigned independently
of shared pages; the manifest reports the enclosing file size.

Coverage CSV is **one row per source file/table/season/league/scope**, with
source and grain columns in addition to the proposed fields. Do not add counts
across overlapping SQLite/CSV representations. Choose a reviewed authoritative
representation before producing a single canonical season matrix. ID counts
exclude nulls; absent measures stay null. `player_season_records` is a source
row count, including possible total/team splits, not unique player-seasons.
Player/game pairs and game/team pairs are distinct counts. PBP/event records
are not player box scores. A team row never establishes player-game coverage.

Zero means an observed zero or a measured 0% availability; blank means not
measurable. Statistical availability is not correctness or completeness.
Different leagues remain separate; missing league is `unknown`, never silently
NBA. BAA/NBA conventions, ABA, shortened seasons, relocations, playoff formats,
Cup finals, play-ins, historical recording rules and total/split treatment all
require explicit validation before promotion. Per-table schema signatures make
schema drift visible; unrecognized grains remain unclassified.

Tiers are separate for basic stats, team Elo, player norms and EAN. B means
observed basic statistics, C means reconstruction/reconciliation needed, and
Unavailable means no defensible support for that model has been established.
No automatic Tier A or certified model eligibility is emitted by this scan.

## Licensing evidence and unresolved decisions

Dataset: https://www.kaggle.com/datasets/wyattowalsh/basketball
Upstream: https://github.com/wyattowalsh/nbadb
Authentication: https://github.com/Kaggle/kaggle-cli/blob/main/docs/README.md

The upstream repository identifies NBA Stats as its data source and licenses
its code under MIT. That **does not establish a license for the underlying
data**. Kaggle's dataset page did not expose readable licensing terms during
initial inspection. The acquisition manifest records Kaggle's actual version
and license claim; do not substitute a notebook's license, a third-party
summary, or the upstream code license.

Publication remains unresolved pending the dataset license text, upstream NBA
terms, attribution/share-alike obligations if applicable, commercial use of
derived statistics, and raw redistribution rights. No clearance is inferred.

## Research decision gates after the first successful audit

1. Report actual season range, unique players/games from one reviewed source,
   individual game and season records, playoff coverage, and era null rates.
2. Identify verified shared IDs or full-name + DOB evidence; quarantine
   ambiguities. Build a crosswalk without changing existing person keys.
3. Reproduce awards baseline, then measure additional resolutions in staging.
4. Backtest award-based Sovereign/Consensus first when awards are validated;
   Scoring Crown/Architect/Bastion need historical qualification rules and stats.
5. Conqueror requires individual postseason game-level performance and the
   86.5% gate. Apex/Standard and two-way research need validated player impact.
6. EAN remains blocked on a predefined achievement catalog, era-normalized
   joint rarity, multiple comparisons/extreme tails/uncertainty, validated
   season-specific impact, and game-level consistency. No invented scores and
   no award-count substitute. Extend PR #215 only after those inputs exist.

Identity merge, ingestion/source priority, franchise mapping, award reruns,
EAN boundaries/deduplication and promotion tests belong to their subsequent
implementation milestones. This PR tests acquisition failure, schema drift,
duplicates, season labels, nulls, coverage grain, read-only isolation and reruns.
