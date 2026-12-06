"""Combine recorded NBA Grand Master research inputs into an owner review roster."""

import argparse
import json
import sqlite3
from collections import Counter, defaultdict
from pathlib import Path

from scripts.backtest_nba_gm_impact import fingerprint, read_csv, write_csv
from src.nba.titles.definitions import NORMS, REQUIRED_NORMS

SCENARIOS = ("baseline", "lower_eligibility", "higher_eligibility")


def build_roster(recipient_rows, impact_rows, crosswalk):
    identities = {}
    for row in crosswalk:
        if row["nba_id"] in identities:
            raise ValueError(f"Duplicate crosswalk NBA ID {row['nba_id']}")
        identities[row["nba_id"]] = row
    names = {}
    base = defaultdict(dict)
    for row in recipient_rows:
        key, code, path = row["person_key"], row["norm"], row["pathway"]
        if not key or code not in NORMS or path not in NORMS[code][2]:
            raise ValueError(f"Invalid historical pathway {key} {code} {path}")
        season = int(row["first_observed_qualifying_season"])
        if season < 1947 or code in base[key]:
            raise ValueError(f"Invalid or duplicate historical norm {key} {code}")
        names[key] = row["player"]
        base[key][code] = season

    scenario_norms = {scenario: defaultdict(dict) for scenario in SCENARIOS}
    evidence = defaultdict(list)
    unresolved = []
    for row in impact_rows:
        scenario, code, path = row["scenario"], row["norm"], row["pathway"]
        if scenario not in scenario_norms:
            continue
        if code not in {"ASC", "STD", "BAS", "CMP", "CON"} or path not in NORMS[code][2]:
            raise ValueError(f"Invalid pilot pathway {code} {path}")
        identity = identities.get(row["nba_id"], {})
        key = identity.get("person_key")
        if not key:
            unresolved.append(row)
            continue
        names[key] = identity["player"]
        season = int(row["season"])
        if season < 1947:
            raise ValueError(f"Invalid impact season {season}")
        per_player = scenario_norms[scenario][key]
        per_player[code] = min(season, per_player.get(code, season))
        if scenario == "baseline":
            evidence[key].append(dict(row, person_key=key, player=names[key]))

    roster = []
    scenario_counts = Counter({scenario: 0 for scenario in SCENARIOS})
    for key, name in sorted(names.items(), key=lambda item: item[1]):
        merged = {}
        for scenario in SCENARIOS:
            seasons = dict(base[key])
            for code, season in scenario_norms[scenario][key].items():
                seasons[code] = min(season, seasons.get(code, season))
            merged[scenario] = seasons
            scenario_counts[scenario] += len(seasons) >= REQUIRED_NORMS
        baseline = merged["baseline"]
        if len(baseline) < REQUIRED_NORMS:
            continue
        impact_dependent = len(base[key]) < REQUIRED_NORMS
        roster.append(dict(
            player=name, person_key=key, distinct_norms=len(baseline),
            historical_route_norms=";".join(sorted(base[key])),
            impact_only_norms=";".join(sorted(baseline.keys() - base[key].keys())),
            third_observed_norm_season=sorted(baseline.values())[REQUIRED_NORMS - 1],
            evidence_class="requires_impact_pilot" if impact_dependent else "historical_routes",
            lower_eligibility_norms=len(merged["lower_eligibility"]),
            higher_eligibility_norms=len(merged["higher_eligibility"]),
            review_status="RESEARCH_ONLY",
        ))
    roster.sort(key=lambda row: (-row["distinct_norms"], row["player"], row["person_key"]))
    keys = {row["person_key"] for row in roster}
    historical = [row for row in recipient_rows if row["person_key"] in keys]
    impact = [row for key in sorted(keys) for row in evidence[key]]

    return roster, historical, impact, unresolved, dict(scenario_counts)


def historical_evidence(db_path, run_id, routes):
    """Check the exact historical run and return original source references."""
    rows = []
    with sqlite3.connect(db_path.resolve().as_uri() + "?mode=ro", uri=True) as db:
        for route in routes:
            key = route["person_key"], route["norm"], route["pathway"]
            original = db.execute(
                "SELECT evaluation_status, qualifying_season, model_version, calculated_value, evidence_reference "
                "FROM norm_evaluations WHERE backtest_run_id=? AND person_key=? AND norm_code=? AND pathway_code=?",
                (run_id, *key),
            ).fetchall()
            season = int(route["first_observed_qualifying_season"])
            if len(original) != 1 or original[0][:2] != ("QUALIFIED", season):
                raise ValueError(f"Historical evidence disagrees with reported route {key}")
            _, _, model, observed, evidence = original[0]
            rows.append(dict(route, research_run_id=run_id, model_version=model,
                             observed_seasons=json.loads(observed), evidence=json.loads(evidence)))
    return rows


def supporting_ranks(routes, rankings):
    indexed = {(row["nba_id"], int(row["season"])): row for row in rankings}
    rules = {
        ("ASC", "first"): ("overall_rank", 1, 3),
        ("ASC", "top_three"): ("overall_rank", 3, 7),
        ("ASC", "consecutive_top_three"): ("overall_rank", 3, 5),
        ("STD", "top_ten"): ("overall_rank", 10, 7),
        ("BAS", "top_five_impact"): ("defense_rank", 5, 6),
        ("CMP", "simultaneous_top_ten"): ("offense_rank", 10, 5),
    }
    results = []
    for route in routes:
        code, path = route["norm"], route["pathway"]
        if (code, path) not in rules:
            raise ValueError(f"Review rank evidence does not cover {code} {path}")
        field, limit, required = rules[code, path]
        declared = {int(season) for season in route["evidence_seasons"].split(";")}
        selected = []
        for year in sorted(declared):
            row = indexed.get((route["nba_id"], year))
            if (not row or int(row[field]) > limit
                    or (code == "CMP" and int(row["defense_rank"]) > limit)):
                raise ValueError(f"Rank evidence disagrees with {route['player']} {path} in {year}")
            selected.append(row)
        season = int(route["season"])
        if len(selected) < required or int(selected[required - 1]["season"]) != season:
            raise ValueError(f"Impact threshold season disagrees for {route['player']} {path}")
        if path == "consecutive_top_three" and not set(range(season - 4, season + 1)) <= declared:
            raise ValueError(f"Impact evidence is not consecutive for {route['player']}")
        results.append(dict(route, rank_evidence=selected[:required]))
    return results


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--historical", type=Path, required=True)
    parser.add_argument("--impact", type=Path, required=True)
    parser.add_argument("--crosswalk", type=Path, required=True)
    parser.add_argument("--historical-db", type=Path, required=True)
    parser.add_argument("--historical-run", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args(argv)
    manifest = json.loads((args.impact / "impact_summary.json").read_text(encoding="utf-8"))
    for path, field in ((args.historical, "baseline_sha256"), (args.crosswalk, "crosswalk_sha256")):
        if fingerprint(path) != manifest[field]:
            raise ValueError(f"{path} does not match the impact run manifest")
    pilot = args.impact / "positive_pathways.csv"
    roster, historical, impact, unresolved, scenarios = build_roster(
        read_csv(args.historical), read_csv(pilot), read_csv(args.crosswalk),
    )
    run_id = json.loads(args.historical_run.read_text(encoding="utf-8"))["run_id"]
    checked = historical_evidence(args.historical_db, run_id, historical)
    ranks_file = args.impact / "season_ranks.csv"
    rank_checks = supporting_ranks(impact, read_csv(ranks_file))
    args.output.mkdir(parents=True, exist_ok=True)
    for name, rows in (("historical_evidence", checked), ("baseline_rank_evidence", rank_checks)):
        with (args.output / f"{name}.jsonl").open("w", encoding="utf-8") as file:
            for row in rows:
                file.write(json.dumps(row, ensure_ascii=False, sort_keys=True) + "\n")
    for name, rows in (("review_roster", roster), ("historical_routes", historical),
                       ("baseline_impact_routes", impact), ("unresolved_impact_routes", unresolved)):
        write_csv(args.output / f"{name}.csv", rows)
    summary = dict(required_norms=REQUIRED_NORMS, provisional_candidates=len(roster),
                   candidate_counts_by_evidence=dict(Counter(row["evidence_class"] for row in roster)),
                   candidate_counts_by_eligibility=scenarios,
                   unresolved_impact_routes=len(unresolved),
                   verified_historical_route_records=len(checked),
                   verified_impact_rank_routes=len(rank_checks),
                   historical_run_id=run_id, ranked_input_sha256=fingerprint(ranks_file),
                   historical_input_sha256=fingerprint(args.historical),
                   impact_input_sha256=fingerprint(pilot), crosswalk_sha256=fingerprint(args.crosswalk))
    (args.output / "summary.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
