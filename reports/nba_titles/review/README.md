# Grand Master owner review

The baseline roster has **19 provisional players**. Seventeen reach three distinct norms using official award and statistical evidence. Giannis Antetokounmpo and Nikola Jokić also need the modern impact pilot.

The review runner checked **60 historical norm records** against the recorded research SQLite run, and **four baseline impact routes** used by roster members against the season-rank rows. Jokić's first-place and consecutive-top-three Ascendancy pathways count as one norm. Rudy Gobert's impact pathway corroborates his award-based Bastion and adds no distinct norm. The third observed norm season is a research milestone. Effective title dates require certification review and earlier coverage checks.

| Eligibility scenario | Candidates | Impact-dependent candidates |
| --- | ---: | --- |
| Baseline, 70% of games and 24 minutes | 19 | Jokić and Antetokounmpo |
| Lower, 65% of games and 20 minutes | 18 | Jokić |
| Higher, 75% of games and 28 minutes | 19 | Jokić and Antetokounmpo |

The review roster carries the earliest observed qualifying season from these inputs. Its checks confirm that each listed historical route points to the corresponding evaluated source record and that the impact evidence satisfies the specified rank threshold. They do not confer certification or resolve unmeasured eras.

## Owner review

- Start with the 17 players whose recorded routes already reach the threshold through awards or statistics. Verify each candidate's source records, canonical identity, the three qualifying norms and their earliest supported season. An earlier unresolved season may affect dating.
- Review the two impact-dependent players with the model sensitivity report. On ESPN's eight Parquet seasons Giannis fell to two qualifying norms under the looser cohort while Jokić remained above the GM threshold in all three trials. On the twenty-six stored seasons ([run 48344683289](https://github.com/ak038819-sudo/College-Football-Coefficient/actions/runs/48344683289), after the floor-time fix) both reach a third provisional norm: Jokić ASC and STD, Giannis STD.
- Keep Conqueror and EAN pending their calibration reviews. Any future pathway approval needs a versioned rule and model, reviewable evidence, and explicit certification authorization.

## Evidence

- [Provisional review roster](review_roster.csv)
- [Historical routes and observed qualification seasons](historical_routes.csv)
- [Impact pathways](baseline_impact_routes.csv) and [supporting season ranks](baseline_rank_evidence.jsonl)
- [Review summary and source fingerprints](summary.json)

Regenerate with the [leaderboard backtest](../leaderboards/README.md) and [bounded impact run](../conqueror/README.md). Use the leaderboard backtest SQLite ledger and its matching run summary. The review runner opens the research ledger read-only and emits a separate historical evidence JSONL with the original source references.

```sh
python -m scripts.build_nba_gm_review \
  --historical reports/nba_titles/leaderboards/norm_recipients.csv \
  --historical-run reports/nba_titles/leaderboards/gm_backtest.json \
  --historical-db /path/to/historical-research.sqlite \
  --impact /path/to/impact-results --crosswalk /path/to/nba_player_crosswalk.csv \
  --output /path/to/gm-review
```
