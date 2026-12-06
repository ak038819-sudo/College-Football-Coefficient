"""Run award-pathway research using the NBA archive or its published identities.

Run from the repository root with python -m scripts.backtest_nba_gm.
"""

import argparse
import csv
import hashlib
import json
import sqlite3
from collections import Counter, defaultdict
from itertools import combinations
from pathlib import Path

from src.nba import awards
from src.nba.people import person_key
from src.nba.titles import definitions, evaluation
from src.nba.titles.research import open_ledger, record_run

MODEL = "nba-awards-research-1"
FIRST_SEASON = 1947
ARCHIVE_START = 2002


def read_export(path):
    index = json.loads((path / "index.js").read_text().partition("=")[2].strip().rstrip(";"))
    people = []
    for athlete, name, _, first, last, *_ in index["players"]:
        profile = (path / f"{athlete}.js").read_text()
        data = json.loads(profile.split("=", 2)[2].strip().rstrip(";"))
        if data["b"]["i"] != athlete:
            raise ValueError(f"Player export identity mismatch for {athlete}")
        people.append({
            "person_key": person_key(athlete), "full_name": name,
            "date_of_birth": data["b"].get("b"), "first_season": first, "last_season": last,
            "career_seasons": sorted({row[0] for row in data["s"] if row[1] == 0 and row[3] > 0}),
            "aliases": data.get("al", []),
        })
    return people


def read_archive(path):
    with sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True) as db:
        db.row_factory = sqlite3.Row
        seasons = defaultdict(set)
        aliases = defaultdict(list)
        for row in db.execute("SELECT person_key, season FROM person_season "
                              "WHERE season_type = 'regular' AND games > 0"):
            seasons[row["person_key"]].add(row["season"])
        for row in db.execute("SELECT person_key, other_key FROM person_alias"):
            aliases[row["person_key"]].append(row["other_key"])
        return [dict(row, career_seasons=sorted(seasons[row["person_key"]]),
                     aliases=aliases[row["person_key"]]) for row in db.execute(awards.PERSON_SQL)]


def resolve(people, raw):
    # Reuse the NBA award pipeline's existing name, DOB and career matching.
    strict, loose = defaultdict(list), defaultdict(list)
    for player in people:
        born = player["date_of_birth"]
        person = dict(player, birth_year=born[:4] if born else None)
        strict[awards.strict_name(person["full_name"])].append(person)
        loose[awards.loose_name(person["full_name"])].append(person)
    stored, unresolved = [], []
    for row in raw:
        player, method = awards.resolve_one(row, strict, loose)
        record = dict(row, resolution=method)
        if player is None or player["aliases"]:
            if player is not None:
                record["resolution"] = "archive alias requires canonical reconciliation"
            unresolved.append(record)
        else:
            stored.append(dict(record, person_key=player["person_key"], season=row["year"]))
    return stored, unresolved


def award_coverage(raw, unresolved, through):
    counts = defaultdict(set)
    gaps = Counter((row["award"], row["year"]) for row in unresolved)
    for row in raw:
        counts[row["award"], row["year"]].add(row["name"])
    coverage = defaultdict(set)
    report = []
    for name, start in sorted(evaluation.AWARD_START.items()):
        minimum = 1 if name in (evaluation.MVP, evaluation.DPOY) else 5
        for season in range(start, through + 1):
            total = len(counts[name, season])
            missing = gaps[name, season]
            complete = total >= minimum and missing == 0
            if complete:
                coverage[name].add(season)
            report.append(dict(award=name, season=season, distinct_labels=total,
                               unresolved_rows=missing, archive_coverage="checked" if complete else "partial"))
    return coverage, report


def run(people, body, through, source_reference, output, ledger):
    raw = [dict(row, source_row=index) for index, row in enumerate(awards.parse(body))
           if row["award"] in evaluation.AWARD_START and row["year"] <= through]
    stored, unresolved = resolve(people, raw)
    covered, coverage = award_coverage(raw, unresolved, through)
    source_reference = dict(source_reference, award_sha256=hashlib.sha256(body).hexdigest(),
                            through_season=through, model_version=MODEL)
    identities = sorted(people, key=lambda person: person["person_key"])
    identity_hash = hashlib.sha256(json.dumps(identities, sort_keys=True).encode()).hexdigest()
    implementation = [Path(path).read_bytes() for path in (
        __file__, awards.__file__, definitions.__file__, evaluation.__file__
    )]
    source_reference["implementation_sha256"] = hashlib.sha256(b"\0".join(implementation)).hexdigest()
    source_reference["identity_sha256"] = identity_hash
    run_id = hashlib.sha256(json.dumps(source_reference, sort_keys=True).encode()).hexdigest()

    by_player = defaultdict(list)
    for row in stored:
        by_player[row["person_key"]].append(row)
    players = []
    pathway_counts = Counter()
    single_path_counts = Counter()
    ledger_rows = []
    recipients = defaultdict(set)
    recipient_rows = []
    eras, lengths, combinations_count = Counter(), Counter(), Counter()
    for player in identities:
        key = player["person_key"]
        evidence = by_player[key]
        seasons = {season for season in player["career_seasons"] if season <= through}
        observed = seasons | {row["season"] for row in evidence}
        # The archive's first season is not necessarily a debut. Preserve the
        # historical uncertainty, including players with a bio but no games.
        if not observed or min(observed) <= ARCHIVE_START:
            last_unknown = min(through, ARCHIVE_START - 1) if observed else through
            possible = observed | set(range(FIRST_SEASON, last_unknown + 1))
        else:
            possible = observed
        pathways = evaluation.evaluate_player(evidence, possible, covered)
        norms = {}
        qualified = []
        for code in definitions.NORMS:
            decisions = {p: row for (norm, p), row in pathways.items() if norm == code}
            status, season, path = evaluation.aggregate(decisions)
            norms[code] = dict(status=status, first_observed_qualifying_season=season,
                               pathway=path, pathways={p: vars(row) for p, row in decisions.items()})
            passing = [p for p, result in decisions.items() if result.status == evaluation.QUALIFIED]
            pathway_counts.update((code, p) for p in passing)
            if len(passing) == 1:
                single_path_counts[code, passing[0]] += 1
            if status == evaluation.QUALIFIED:
                recipients[code].add(key)
                qualified.append(code)
                recipient_rows.append(dict(norm=code, person_key=key, player=player["full_name"],
                                           first_observed_qualifying_season=season, pathway=path))
        for (code, path), row in pathways.items():
            ref = json.dumps({"source_award_sha256": source_reference["award_sha256"],
                              "source_rows": [item["source_row"] for item in evidence]})
            coverage_state = (
                "UNRESOLVED" if row.status == evaluation.INSUFFICIENT_DATA else "DECISIVE"
            )
            ledger_rows.append((key, code, path, definitions.VERSION, MODEL, row.status,
                                json.dumps(row.observed), row.required, row.earned_season,
                                coverage_state, ref, run_id))
        research_gm = len(qualified) >= definitions.REQUIRED_NORMS
        if research_gm:
            combinations_count.update(combinations(sorted(qualified), 3))
        if observed:
            eras[(min(observed) // 10 * 10, len(qualified))] += 1
        lengths[(len(seasons), len(qualified))] += 1
        players.append(dict(person_key=key, player=player["full_name"],
                            observed_career_seasons=sorted(observed),
                            archive_playing_seasons=sorted(seasons),
                            unresolved_early_career=possible != observed,
                            norms=norms, research_qualified_norms=len(qualified),
                            research_gm=research_gm, certified_norms=None))

    overlap = []
    for left, right in combinations(definitions.NORMS, 2):
        either = recipients[left] | recipients[right]
        both = recipients[left] & recipients[right]
        available = {"SOV", "CNS", "BAS"}
        overlap.append(dict(left=left, right=right, intersection=len(both), union=len(either),
                            jaccard=len(both) / len(either) if either and {left, right} <= available else None,
                            gm_with_both=sum(row["research_gm"] and row["person_key"] in both
                                             for row in players)))

    counts = Counter(player["research_qualified_norms"] for player in players)
    summary = dict(
        run_id=run_id, rules=definitions.VERSION, source=source_reference,
        canonical_profiles=len(people), profiles_with_archive_games=sum(bool(p["career_seasons"]) for p in people),
        award_rows=len(raw), resolved_rows=len(stored), unresolved_rows=len(unresolved),
        unresolved_labels=len({row["name"] for row in unresolved}),
        unresolved_players=sum(any(norm["status"] == evaluation.INSUFFICIENT_DATA
                                   for norm in p["norms"].values()) for p in players),
        award_norm_unresolved={code: sum(p["norms"][code]["status"] == evaluation.INSUFFICIENT_DATA
                                         for p in players) for code in ("SOV", "CNS", "BAS")},
        recipients={code: len(recipients[code]) for code in definitions.NORMS},
        pathway_sensitivity=[
            dict(norm=code, pathway=path, qualified=count,
                 norm_recipients_lost_if_removed=single_path_counts[code, path])
            for (code, path), count in sorted(pathway_counts.items())
        ],
        research_gm=sum(p["research_gm"] for p in players),
        norm_distribution={number: counts[number] for number in range(11)},
        observed_debut_decades=[[*key, count] for key, count in sorted(eras.items())],
        archive_career_length=[[*key, count] for key, count in sorted(lengths.items())],
        gm_combinations=[[list(key), count] for key, count in combinations_count.most_common()],
        ean_contribution=None,
    )
    output.mkdir(parents=True, exist_ok=True)
    for filename, rows in (
        ("norm_recipients.csv", recipient_rows), ("unresolved_award_identities.csv", unresolved),
        ("historical_coverage.csv", coverage), ("norm_overlap.csv", overlap),
        ("player_qualification.csv", [
            dict(person_key=p["person_key"], player=p["player"],
                 observed_career_seasons=" ".join(map(str, p["observed_career_seasons"])),
                 research_qualified_norms=p["research_qualified_norms"], research_gm=p["research_gm"],
                 **{code: result["status"] for code, result in p["norms"].items()}) for p in players
        ]),
    ):
        if rows:
            with (output / filename).open("w", newline="", encoding="utf-8") as file:
                writer = csv.DictWriter(file, fieldnames=list(rows[0]), lineterminator="\n")
                writer.writeheader()
                writer.writerows(rows)
        else:
            (output / filename).write_text("", encoding="utf-8")
    (output / "gm_backtest.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    with (output / "player_evaluations.jsonl").open("w", encoding="utf-8") as file:
        for player in players:
            file.write(json.dumps(player, sort_keys=True) + "\n")
    record_run(ledger, run_id, source_reference, ledger_rows)
    return summary


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    identities = parser.add_mutually_exclusive_group(required=True)
    identities.add_argument("--people-export", type=Path)
    identities.add_argument("--archive-db", type=Path)
    parser.add_argument("--awards", type=Path, required=True, help="Saved HoopsHype awards JSON")
    parser.add_argument("--identity-version", required=True, help="Archive snapshot or export commit")
    parser.add_argument("--awards-source", default=awards.AWARDS_URL)
    parser.add_argument("--through", type=int, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--research-db", type=Path, required=True)
    args = parser.parse_args(argv)
    people = read_export(args.people_export) if args.people_export else read_archive(args.archive_db)
    with open_ledger(args.research_db) as ledger:
        result = run(people, args.awards.read_bytes(), args.through, {
            "award_source": args.awards_source, "identity_version": args.identity_version,
            "identity_kind": "people_export" if args.people_export else "archive_db",
        }, args.output, ledger)
    print(json.dumps({key: result[key] for key in
                      ("canonical_profiles", "award_rows", "resolved_rows", "unresolved_rows",
                       "recipients", "research_gm")}, indent=2))


if __name__ == "__main__":
    main()
