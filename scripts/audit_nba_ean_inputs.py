"""Audit measured regular-season inputs for the PR #215 EAN scorer."""

import argparse
import json
from collections import Counter, defaultdict
from fractions import Fraction
from math import ceil, log, log1p
from pathlib import Path

from scripts.backtest_nba_gm_impact import fingerprint, read_csv, write_csv
from src.nba import ean, net_points
from src.nba.titles import ean_norm
from src.nba.titles.impact import aggregate_games, inspect_games, missing_sample_bound, percentile_bounds

CASES = (
    ("201939", 2016, "Stephen Curry"), ("201566", 2017, "Russell Westbrook"),
    ("76375", 1962, "Wilt Chamberlain"), ("600015", 1962, "Oscar Robertson"),
    ("893", 1988, "Michael Jordan"), ("165", 1994, "Hakeem Olajuwon"),
    ("406", 2000, "Shaquille O’Neal"), ("2544", 2013, "LeBron James"),
    ("203999", 2022, "Nikola Jokić"),
)


def sustained_bounds(appearances, scheduled, eligible, elite_lower, elite_upper, unknown):
    """Missing games can add zero through unknown eligible elite appearances."""
    if not eligible + unknown or not scheduled:
        raise ValueError("Sustained excellence requires observed or unresolved appearances")
    participation = min(Fraction(appearances, scheduled), 1)
    multiplier = Fraction(40, eligible + unknown)
    base = 60 * participation
    return participation, base + multiplier * elite_lower, base + multiplier * (elite_upper + unknown)


def inputs(schedule, grades, ranked, official_logs=(), *, elite_percentile=90):
    games, by_game, rejected, _ = inspect_games(schedule, grades)
    regular = {key for key, game in games.items() if game["game_type"] == "regular_season"}
    missed = regular & rejected.keys()
    missing = missing_sample_bound(missed, games, official_logs)
    if missing is None:
        raise ValueError("Cannot bound missing EAN regular-season sample")
    appearances = defaultdict(set)
    team_counts = Counter(team for key in regular for team in
                          (games[key]["home_team_id"], games[key]["away_team_id"]))
    sample, unknown = defaultdict(list), Counter()
    for key in sorted(regular - missed):
        for row in by_game[key]:
            player = row["player_id"]
            appearances[player].add((key, row["team_id"]))
            if row["seconds_played"] >= 24 * 60:
                sample[player].append(sum(aggregate_games([row])))
    for row in official_logs:
        if row["game_id"] in missed and row["min"] and row["min"] > 0:
            appearances[row["player_id"]].add((row["game_id"], row["team_id"]))
            unknown[row["player_id"]] += 1
    scores = [value for rows in sample.values() for value in rows]
    if len(ranked) < 2 or not scores:
        raise ValueError("EAN diagnostics require a measured season and cohort of at least two players")
    lower, upper = percentile_bounds(scores, elite_percentile, missing)
    official_appearances = defaultdict(set)
    if missed:
        for row in official_logs:
            if row["game_id"] in regular and row["min"] and row["min"] > 0:
                official_appearances[row["player_id"]].add((row["game_id"], row["team_id"]))
    for row in ranked:
        player = row["nba_id"]
        played = (official_appearances if row.get("source") == "espn_season_totals_nba_game_logs"
                  else appearances)[player]
        if len(played) != int(row["games"]):
            raise ValueError(f"Appearance count disagrees with season evidence for {player}")
        count = max(team_counts[team] for _, team in played)
        percentile = Fraction(100 * (len(ranked) - int(row["overall_rank"])), len(ranked) - 1)
        player_scores = sample[player]
        a, s_low, s_high = sustained_bounds(
            len(played), count, len(player_scores),
            sum(upper is not None and value >= upper for value in player_scores),
            sum(lower is None or value >= lower for value in player_scores),
            unknown[player],
        )
        # PR #215's own evaluator with rarity at its maximum. The EAS it
        # returns is this season's optimistic ceiling and its decision
        # says whether the four gates that do not read rarity could be
        # met, so neither the weights nor the thresholds are restated
        # here. A ceiling is never a norm: rarity is still unscored, so
        # every row's own decision stays INSUFFICIENT_DATA.
        ceiling = ean_norm.ceiling(player, row["season"], impact=percentile,
                                   sustained=s_high, participation=a)
        yield dict(season=int(row["season"]), nba_id=player, cohort=len(ranked),
                   participation=round(float(a), 6), impact=round(float(percentile), 6),
                   sustained_lower=round(float(s_low), 6), sustained_upper=round(float(s_high), 6),
                   score_ceiling=round(ceiling.eas, 6),
                   potentially_meets_nonrarity_gates=ceiling.decision is ean.Decision.QUALIFIED,
                   decision=ean_norm.UNSCORED_RARITY.decision.value,
                   reason=ean_norm.UNSCORED_RARITY.reason)


def sample_floor(alpha=0.05):
    """IID zero-exceedance sample floor for the rarity gate's adjusted tail."""
    probability = 10 ** (-4 * 0.95)
    return probability, ceil(log(alpha) / log1p(-probability))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--grades", type=Path, required=True)
    parser.add_argument("--logs", type=Path, required=True)
    parser.add_argument("--impact-run", type=Path, required=True)
    parser.add_argument("--crosswalk", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--elite-percentile", type=int, choices=(80, 85, 90), default=90)
    args = parser.parse_args(argv)
    identities = {row["nba_id"]: row["player"] for row in read_csv(args.crosswalk)}
    source_manifest = json.loads((args.impact_run / "impact_summary.json").read_text())["source_files"]
    ranked = defaultdict(list)
    for row in read_csv(args.impact_run / "season_ranks.csv"):
        ranked[int(row["season"])].append(row)
    diagnostic, evidence = [], {}
    for season, players in sorted(ranked.items()):
        paths = {kind: args.grades / f"{season}-{kind}.parquet" for kind in ("games", "grades")}
        logs = args.logs / f"{season}-nba-logs.parquet"
        if logs.exists():
            paths["logs"] = logs
        evidence[season] = {kind: fingerprint(file) for kind, file in paths.items()}
        saved = source_manifest[str(season)]
        for kind in ("games", "grades", "nba-logs"):
            if kind in saved and evidence[season].get("logs" if kind == "nba-logs" else kind) != saved[kind]["sha256"]:
                raise ValueError(f"{season} {kind} snapshot differs from the impact run")
        rows = inputs(net_points.read(paths["games"]), net_points.read(paths["grades"]), players,
                      net_points.read(logs) if logs.exists() else (), elite_percentile=args.elite_percentile)
        for sample in rows:
            diagnostic.append(dict(sample, player=identities.get(sample["nba_id"], "")))
    keyed = {(row["nba_id"], row["season"]): row for row in diagnostic}
    seasons = set(ranked)
    cases = []
    for player, season, name in CASES:
        case = keyed.get((player, season))
        if case is None:
            case = dict(nba_id=player, season=season, decision="INSUFFICIENT_DATA",
                        reason="outside_measured_seasons" if season not in seasons else "outside_ranked_cohort")
        cases.append(dict(case, player=name))
    probability, iid_floor = sample_floor()
    counts = Counter(row["season"] for row in diagnostic)
    summary = dict(elite_game_percentile=args.elite_percentile, measured_seasons=sorted(seasons), player_seasons=len(diagnostic),
                   player_seasons_by_year=dict(sorted(counts.items())),
                   possible_with_perfect_rarity=sum(row["potentially_meets_nonrarity_gates"] for row in diagnostic),
                   max_sustained_upper=max(row["sustained_upper"] for row in diagnostic),
                   max_score_ceiling=max(row["score_ceiling"] for row in diagnostic),
                   rarity_tail_probability=probability, iid_zero_exceedance_sample_floor_95=iid_floor,
                   source_sha256=evidence, ranked_input_sha256=fingerprint(args.impact_run / "season_ranks.csv"),
                   crosswalk_sha256=fingerprint(args.crosswalk))
    args.output.mkdir(parents=True, exist_ok=True)
    write_csv(args.output / "ean_input_diagnostics.csv", diagnostic)
    write_csv(args.output / "validation_cases.csv", cases)
    (args.output / "summary.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({key: value for key, value in summary.items() if key != "source_sha256"}, indent=2))


if __name__ == "__main__":
    main()
