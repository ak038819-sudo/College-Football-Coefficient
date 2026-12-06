"""Run measured NBA impact trials without issuing or persisting GM certifications."""

import argparse
import csv
import hashlib
import json
from collections import Counter, defaultdict
from fractions import Fraction
from pathlib import Path

from src.nba import net_points
from src.nba.titles import impact


def write_csv(path, rows):
    fields = list(dict.fromkeys(key for row in rows for key in row))
    with path.open("w", encoding="utf-8", newline="") as file:
        if fields:
            writer = csv.DictWriter(file, fields, lineterminator="\n")
            writer.writeheader()
            writer.writerows(rows)


def read_csv(path):
    with path.open(encoding="utf-8", newline="") as file:
        return list(csv.DictReader(file))


def fingerprint(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def pilot(source, output, crosswalk, baseline, seasons):
    identities = {row["nba_id"]: row for row in read_csv(crosswalk)}
    existing = defaultdict(set)
    for row in read_csv(baseline):
        existing[row["person_key"]].add(row["norm"])
    manifests = {}
    rankings, campaigns, coverage, reviews, sensitivity = [], [], [], [], []
    scenarios = (
        ("baseline", Fraction(7, 10), 24, 90, 10),
        ("lower_eligibility", Fraction(65, 100), 20, 90, 10),
        ("higher_eligibility", Fraction(75, 100), 28, 90, 10),
        ("playoff_threshold_85", Fraction(7, 10), 24, 85, 10),
        ("playoff_minimum_8", Fraction(7, 10), 24, 90, 8),
    )
    by_scenario = defaultdict(list)
    for season in seasons:
        paths = {kind: source / f"{season}-{kind}.parquet" for kind in ("games", "grades")}
        manifests[season] = {
            kind: dict(url=net_points.asset_url(kind, season), sha256=fingerprint(path))
            for kind, path in paths.items()
        }
        schedule, grades = (net_points.read(paths[kind]) for kind in ("games", "grades"))
        if any(row["season"] != season for row in [*schedule, *grades]):
            raise ValueError(f"Unexpected source season in {season}")
        for label, participation, minutes, percentile, length in scenarios:
            ranked, runs, report, review = impact.season_trial(
                season, schedule, grades, participation=participation, minutes=minutes,
                elite_percentile=percentile, playoff_minimum=length,
            )
            by_scenario[label].extend(ranked)
            decided = [row for row in runs if row["status"] != "insufficient_data"]
            best = max(decided, key=lambda row: Fraction(row["elite_games"], row["team_games"]), default=None)
            sensitivity.append(dict(season=season, scenario=label, eligible_players=len(ranked),
                                    elite_playoff_cutoff=report.get("elite_grade_cutoff"),
                                    campaigns_evaluated=len(decided),
                                    conqueror_passes=sum(row["status"] == "qualified" for row in runs),
                                    best_nba_id=best["nba_id"] if best else None,
                                    best_player=identities.get(best["nba_id"], {}).get("player") if best else None,
                                    best_elite_games=best["elite_games"] if best else None,
                                    best_team_games=best["team_games"] if best else None))
            if label == "baseline":
                rankings.extend(ranked)
                campaigns.extend(runs)
                coverage.append(report)
                reviews.extend(review)
    candidates = []
    for label, rows in by_scenario.items():
        by_player = defaultdict(list)
        for row in rows:
            by_player[row["nba_id"]].append(row)
        for nba_id, player_rows in sorted(by_player.items()):
            for code, path, year, evidence in impact.qualifying_impact_paths(player_rows):
                candidates.append(dict(scenario=label, nba_id=nba_id,
                                       player=identities.get(nba_id, {}).get("player"),
                                       norm=code, pathway=path, season=year,
                                       evidence_seasons=";".join(map(str, evidence))))
    for row in campaigns:
        if row["status"] == "qualified":
            candidates.append(dict(scenario="baseline", nba_id=row["nba_id"],
                                   player=identities.get(row["nba_id"], {}).get("player"),
                                   norm="CON", pathway="elite_run", season=row["season"],
                                   evidence_seasons=str(row["season"])))
    additions = defaultdict(set)
    for row in candidates:
        if row["scenario"] == "baseline":
            additions[row["nba_id"]].add(row["norm"])
    added_gm = []
    for nba_id, norms in sorted(additions.items()):
        identity = identities.get(nba_id, {})
        key = identity.get("person_key")
        if not key:
            continue
        before = existing.get(key, set())
        if len(before) < 3 <= len(before | norms):
            added_gm.append(dict(nba_id=nba_id, player=identity["player"], prior_norms=sorted(before),
                                 provisional_impact_norms=sorted(norms - before)))
    cohort = defaultdict(list)
    for row in rankings:
        cohort[row["nba_id"]].append(row)
    leaders = []
    for nba_id, rows in cohort.items():
        tally = dict(first=sum(r["overall_rank"] == 1 for r in rows),
                     top_three=sum(r["overall_rank"] <= 3 for r in rows),
                     top_ten=sum(r["overall_rank"] <= 10 for r in rows),
                     defensive_top_five=sum(r["defense_rank"] <= 5 for r in rows),
                     simultaneous_top_ten=sum(r["offense_rank"] <= 10 and r["defense_rank"] <= 10 for r in rows))
        if any(tally.values()):
            leaders.append(dict(nba_id=nba_id, player=identities.get(nba_id, {}).get("player"), **tally))
    leaders.sort(key=lambda row: (-row["first"], -row["top_three"], -row["top_ten"], row["nba_id"]))
    summary = dict(model=impact.MODEL, source_files=manifests, crosswalk_sha256=fingerprint(crosswalk),
                   baseline_sha256=fingerprint(baseline),
                   evaluated_seasons=[row["season"] for row in coverage if row["rank_status"] == "evaluated"],
                   ranked_player_seasons=len(rankings),
                   campaign_status=dict(sorted(Counter(row["status"] for row in campaigns).items())),
                   positive_impact_paths=dict(sorted(Counter(
                       row["norm"] for row in candidates if row["scenario"] == "baseline"
                   ).items())),
                   additional_provisional_gm_cases=added_gm)
    output.mkdir(parents=True, exist_ok=True)
    for name, rows in (("season_coverage", coverage), ("game_audit", reviews),
                       ("season_ranks", rankings), ("playoff_campaigns", campaigns),
                       ("sensitivity", sensitivity), ("positive_pathways", candidates),
                       ("career_trial_counts", leaders)):
        write_csv(output / f"{name}.csv", rows)
    (output / "impact_summary.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    return summary


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", required=True, type=Path, help="Saved ESPN grades and NBA game Parquets")
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--crosswalk", required=True, type=Path)
    parser.add_argument("--baseline", required=True, type=Path)
    parser.add_argument("--seasons", nargs="+", type=int, default=list(range(2019, 2027)))
    args = parser.parse_args(argv)
    summary = pilot(args.source, args.output, args.crosswalk, args.baseline,
                    sorted(set(args.seasons)))
    print(json.dumps({key: value for key, value in summary.items() if key != "source_files"}, indent=2))


if __name__ == "__main__":
    main()
