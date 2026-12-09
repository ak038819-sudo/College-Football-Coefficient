# NBA Grand Master v1.0 research

A player needs three distinct certified GM norms. A pathway may independently qualify a norm, and multiple pathways for the same norm still contribute one. Version 1.0 registers ASC, STD, CON, SOV, SCR, ARC, BAS, CNS, CMP and EAN.

## Research and storage

NBA schema version 8 adds title and norm definitions, title-to-norm membership, versioned pathways, permanent player title and norm ledgers, evidence, and the certification audit. Existing SQLite databases migrate through the usual NBA connection entry point. A separate SQLite file stores the research run and its pathway evaluations. The runner refuses a database that already contains production tables. The optional archive database input is opened read-only.

The awards evaluator accepts canonical person keys, deduplicates award seasons, and handles MVP winners independently of voting coverage. It evaluates six-season Consensus windows over consecutive season-ending years. A defensible positive can stand even when another pathway remains unresolved. First qualifying seasons in reports reflect the earliest **observed** qualifying evidence.

A certification transaction requires explicit runtime authorization, the exact approved pathway and model version, a review reference, and source evidence. Approved pathways default to zero. The certification ledger records evidence hashes and links a title to the three norms that established it. Subsequent certifications preserve the original title record. Corrections are explicit and audited, and the replacement and re-adjudication workflow is now built: see below.

This branch has no certification command, scheduler, public GM export, or UI integration. A future authority-controlled certification workflow needs candidate-to-research evidence verification, historical review and owner approval before enabling any pathway. The ordinary NBA achievement export stays on its existing path.

## Reproduce the award backtest

Use the committed NBA People exports at Elocast revision `d168d58df7dfeca171961293c05add82cd70a1af`, and use the pinned HoopsHype file below. The report records the award and identity digests. Run these commands from the repository root.

```sh
awards_source=https://raw.githubusercontent.com/jsierrahoopshype/nba-player-data/c8681d1dbc35cb4b00bb4bbda1d7172f7779d3ad/awards.json
curl -fsSL "$awards_source" -o /tmp/elocast-nba-awards.json
mkdir -p /tmp/elocast-gm
python -m scripts.backtest_nba_gm \
  --people-export ui/data/nba/people \
  --identity-version d168d58df7dfeca171961293c05add82cd70a1af \
  --awards /tmp/elocast-nba-awards.json --awards-source "$awards_source" \
  --through 2026 --output /tmp/elocast-gm \
  --research-db /tmp/elocast-gm/research.sqlite
```

The full per-player CSV and pathway JSONL are generated locally. The repository includes recipient lists, source coverage, unresolved awards, overlap and summary metrics under [reports/nba_titles](../reports/nba_titles).

The [historical follow-up](../reports/nba_titles/historical/README.md) adds NBA roster IDs, official NBA award articles and available MVP ballots.

## Statistical norms from season totals

Scoring Crown and Architect are the only norms that read a statistic, and
they now read it from player season totals rather than from the Guide's
printed tables. `src/nba/titles/season_totals.py` ranks the seasons;
`--season-totals` on the backtest selects it, and it cannot be combined
with `--nba-guide`. Seasons through 2021-22 come from a pinned archive
committed with its provenance at `data/nba/gm/player_season_totals.csv`,
and 2022-23 onward from Elocast's own committed people export.

The era rule is measured, not assumed: a total before 1969-70, an average
from 1969-70 with the league's 70-games-or-1,400-points minimum scaled to
a shortened schedule. On that rule the totals return every one of the 160
champions the Guide published, which is what `--published-champions`
checks. All 160 seasons now resolve, against 146 from the printed tables,
and Architect rises from 13 recipients to 15. The three-norm field is
unchanged at 17. The run, the two-source overlap and the one published
figure the totals contradict are in
[reports/nba_titles/statistics](../reports/nba_titles/statistics/README.md).

Ascendancy, Standard, Conqueror and Complete Player read rankings rather
than totals and are untouched by this.

## EAN and remaining data work

[PR #215](https://github.com/ak038819-sudo/College-Football-Coefficient/pull/215) is an open draft on `research/ean-v03-scoring` at `c0f94c3fdbeee3fc25187bb12136f6439412dab9`. Its EAN evaluator already checks the score and component gates. It assumes validated inputs and rounds the returned EAS after applying the gates.

**That evaluator is now the one this layer uses.** `src/nba/ean.py`, `scripts/backtest_ean.py`, `tests/test_nba_ean.py` and `docs/nba-ean-v03.md` are copied here from that commit unchanged, byte for byte, so the draft can still merge without a conflict and so there is one definition of the weights and the five gates. All 11 of its scorer tests pass here. `src/nba/titles/ean_norm.py` holds the two things the GM ledger needs and the draft does not give.

The first is the RARITY CEILING. Rarity is unscored on every measured season, so the input audit asks what a season would reach if rarity were perfect — and that question is the draft's own `evaluate` with rarity at its maximum. `scripts/audit_nba_ean_inputs.py` no longer restates `45 + 0.4 I + 0.15 S` or the thresholds 98, 80, 95 and 0.70 beside its diagnostic; it calls the scorer, so a change to `EANConfig` moves the audit with it. The audit has NOT been re-run against the real snapshots, because it needs an `nba_player_crosswalk.csv` that is not in the repository; the substitution applies the same weights to the same inputs, so its published figures should stand. Its rows still come out INSUFFICIENT_DATA: a ceiling is never a norm.

The second is the FIRST QUALIFYING SEASON. The draft's `career_recipients` ranks a career on EAS, which is right for its own report and wrong for a ledger that records when a norm was earned, so `ean_norm.first_qualifying` is a separate selector over the same evaluated rows, breaking a tie within one season on the higher score and then on the profile name. Neither function is changed; both read the same rows.

One difference is worth naming: the audit measures its inputs as exact `Fraction`s and the shared evaluator totals them in float, because its weights are floats. That is a last-bit difference on a diagnostic that asks whether a season could conceivably pass, and the highest ceiling measured is nowhere near a gate. The [measured EAN input audit](../reports/nba_titles/ean/README.md) tests participation and game-level consistency in eight seasons while rarity and earlier historical coverage remain unresolved. [Conqueror is flagged for calibration review](../reports/nba_titles/conqueror/README.md#calibration-status). The [wider impact sample](../reports/nba_titles/impact_wider/README.md) found why neither flag can be cleared yet, and it is not the thresholds: there is NOT ONE PLAYOFF GRADE in `player_net_points`, in any season: `src/nba/player_impact.py` estimates regular-season appearances only and `net_points.crosswalk_games` imports regular-season games only, so the database path cannot calibrate Conqueror in any season, and the earlier Parquet runs could only because they read ESPN's archive directly. **A correction**, measured 2026-12-06: an earlier version of this paragraph said the published rating counts playoff appearances for a career rated from 2018-19 and not for one rated earlier. It does not. The rating is symmetric — no career's postseason counts — so nothing has to move. See [the postseason measurement](nba-postseason-impact-measurement.md) and [its results](../reports/nba_titles/postseason/README.md), which found the estimate holds about as well in the playoffs as in the regular season and that published ratings barely move. **A second correction**, measured 2026-12-09: an earlier version also said sixteen of the twenty-four stored seasons were short of their own schedule and that only four came out ranked. The shortfall was real but tiny; what cost the other seasons was the pilot's own floor-time guard, which allowed a club thirty seconds either side of a full game while `person_game.minutes` is whole minutes from 2005-06 on. It rejected 985 of 1,218 games in 2005-06 and 950 to 996 a season through 2017-18 for a rounding artefact. `impact.minute_slack` now reads its input's precision. In [run 48344683289](https://github.com/ak038819-sudo/College-Football-Coefficient/actions/runs/48344683289) all twenty-six stored seasons reach the ranking stage — twelve evaluated outright, fourteen bounded — carrying 2,465 ranked player-seasons against 577 before, and both Jokić and Giannis reach a third provisional norm from the pilot.

The historical follow-up begins the official awards cross-check and player crosswalk. The remaining award work is to resolve aliases and add the missing season-level ballots, then rerun and review the recipient evidence. The [historical ingestion documentation](nba-historical-ingestion.md) records team-game data back to 1946–47. The committed extract contains 37,214 team-game records across 54 distinct seasons and has no rows for 1960–61. Its columns contain team IDs, scores and game metadata. Player season totals, the official scoring and assists titles and the era-specific qualification rules are now committed and measured; see the statistical norms section above. Impact norms require validated league-wide rankings and player-game inputs, including a check of Conqueror playoff-length and elite-performance defaults.

## Administrative correction and re-adjudication

A certification can be wrong — a source record withdrawn, a selection count misread, a season misdated — so the ledger needs a way to correct one that does not take a title from someone who still qualifies for it. The prototype did exactly that: `revoke_norm` withdrew the norm and marked every title that cited it REVOKED, so a man who held four norms and lost one lost the title too, permanently, with no way back. `scripts/` had no correction entry point at all.

**`certification._adjudicate` is now the only place a title's state is decided**, and every write path runs it inside its own transaction, so a title can never disagree with the norms beneath it. It has four outcomes: certify a new title, withdraw one whose person is now short of the required count, restore and re-date one whose count is restored, and leave alone one that already agrees. Re-adjudication writes a `READJUDICATE_TITLE` audit event carrying the previous row and the previous supporting norm ids.

**A certified title moves only under a correction.** Certifying a further norm never re-dates a title the person already holds, even where that norm was earned earlier than the three the title was awarded on — it was adjudicated on the record as it stood, and a later addition is not a finding that the adjudication was wrong. A revocation or a replacement *is* such a finding, so it re-adjudicates on the whole certified record and the earned season can move either way. That is why a correction takes an actor and a reason and a plain certification does not.

**`replace_norm` corrects a norm in place.** `player_norms` holds at most one row a person a norm, so a corrected pathway, season, date or evidence replaces the row rather than joining it; the `REPLACE_NORM` audit event carries the whole previous row and the hashes of the evidence it stood on, so the superseded certification is reconstructible from `certification_audit`, which is where this layer keeps its history. The replacement is checked exactly as a fresh candidate is — an approved pathway and model, a QUALIFIED evaluation, reproducible evidence, a date inside the season it claims — and it must name the same norm and the same person, because replacing SOV with CNS is a revocation and a certification rather than one correction. Both operations refuse a norm that is not currently certified, so a second revocation cannot re-adjudicate a title on a stale basis.

A withdrawn norm keeps its `norm_evidence` rows and a withdrawn title keeps its `title_norm_evidence` links, because the reason for the withdrawal may itself be disputed. Nothing here is enabled by default: both calls raise `PermissionError` without `enabled=True`, an actor and a reason, exactly as `certify` and `approve_pathway` do.

## Owner review

The [provisional GM review roster](../reports/nba_titles/review/README.md) reconciles the historical research ledger with the modern impact pilot and identifies the players whose third norm depends on modern impact. [EAN's elite-game benchmark is flagged for recalibration](../reports/nba_titles/ean/README.md#calibration-status).

### Flagged for further review: the appearance-precision tolerance

**Austin, 2026-12-09: "good enough for now, but flag it for further review."**

`impact.minute_slack` allows a club half a minute a man where every
appearance in the game is a whole number of minutes, and thirty seconds
flat otherwise. It replaced a flat thirty seconds, which rejected 985 of
1,218 games in 2005-06 and 950 to 996 a season through 2017-18 for a
rounding artefact rather than a missing player, and it is what lets all
twenty-six stored seasons reach the ranking stage. It is NOT settled:

- **Half a minute a man is the worst case, not the measured case.** It is
  the bound where no two roundings cancel; with eleven independent
  roundings the real spread is much tighter, so the tolerance is loose by
  design. A measured bound (or a per-club residual distribution) would be
  tighter and would say what it is actually admitting.
- **It scales with the number of appearances.** A club that played
  fifteen men buys 7.5 minutes; a club that played eight buys four. That
  is the right direction but the slope has not been checked against the
  data.
- **It reads precision per game, per club.** A game where one club's rows
  are exact and the other's are whole minutes gets two different
  tolerances, which is correct for the input and worth confirming is
  correct for the claim.
- **It admits games it should perhaps bound instead.** `season_trial`
  already distinguishes `evaluated` from `bounded`; a game inside the
  generous tolerance but outside the exact one could be admitted as a
  bounded observation rather than a clean one.

Nothing certifies on it — every certification gate is disabled — so the
exposure is confined to the research reports' cutoffs and to the two
provisional third norms (Jokić ASC/STD, Giannis STD) that the wider
sample produces. Those two should be re-read once the tolerance is
settled.
