"""Run award-pathway research using the NBA archive or its published identities.

Run from the repository root with python -m scripts.backtest_nba_gm.
"""

import argparse
import csv
import hashlib
import json
import sqlite3
from collections import Counter, defaultdict
from functools import partial
from itertools import combinations
from pathlib import Path

from src.nba import awards
from src.nba.people import person_key
from src.nba.titles import (award_sources, definitions, evaluation, season_totals,
                             statistical_sources)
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


def resolve(people, raw, *, ambiguous_names=frozenset(), aliases=None):
    # Reuse the NBA award pipeline's existing name, DOB and career matching.
    strict, loose = defaultdict(list), defaultdict(list)
    for player in people:
        born = player["date_of_birth"]
        person = dict(player, birth_year=born[:4] if born else None)
        strict[awards.strict_name(person["full_name"])].append(person)
        loose[awards.loose_name(person["full_name"])].append(person)
    stored, unresolved = [], []
    for row in raw:
        name, _ = awards.split_birth_year(row["name"])
        label = awards.strict_name(name)
        alias = (aliases or {}).get((label, row["year"]))
        if alias:
            key, source = alias
            stored.append(dict(row, resolution="reviewed NBA identity", identity_source=source,
                               person_key=key, season=row["year"]))
            continue
        if label in ambiguous_names:
            unresolved.append(dict(row, resolution="NBA roster or archive identity ambiguous"))
            continue
        player, method = awards.resolve_one(row, strict, loose)
        record = dict(row, resolution=method)
        if player is None or player["aliases"]:
            if player is not None:
                record["resolution"] = "archive alias requires canonical reconciliation"
            unresolved.append(record)
        else:
            stored.append(dict(record, person_key=player["person_key"], season=row["year"]))
    return stored, unresolved


def reviewed_aliases(body, people, crosswalk):
    by_id = {row["nba_id"]: row for row in crosswalk}
    by_key = {row["person_key"]: row for row in people}
    aliases = {}
    for row in csv.DictReader(body.decode().splitlines()):
        nba_id = int(row["nba_id"])
        target = by_id[nba_id]
        key = target["person_key"]
        if not key:
            key = f"nba:nba:player:{nba_id}"
            if key not in by_key:
                player = dict(person_key=key, full_name=target["player"], date_of_birth=None,
                              first_season=None, last_season=None, career_seasons=[], aliases=[])
                people.append(player)
                by_key[key] = player
        label = awards.strict_name(row["source_name"])
        if not label or not row["identity_source"].startswith("https://"):
            raise ValueError("Reviewed identity needs a name and source URL")
        for season in range(int(row["first_season"]), int(row["last_season"]) + 1):
            index = label, season
            value = key, row["identity_source"]
            if index in aliases and aliases[index] != value:
                raise ValueError(f"Conflicting reviewed aliases for {index}")
            aliases[index] = value
    return aliases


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


def run(people, body, through, source_reference, output, ledger, *,
        nba_roster=None, nba_mvp=None, nba_dpoy=None, nba_all_nba=None,
        nba_all_defense=None, ballot_dir=None, alias_rows=None, guide_text=None,
        totals=None):
    source_reference = dict(source_reference)
    crosswalk, official_audit, ballot_audit = [], [], []
    ranks, completed_ballots = {}, set()
    official = []
    resolve_source = resolve
    archive_count = len(people)
    if nba_roster is not None:
        people, crosswalk = award_sources.historical_identities(people, nba_roster)
        source_reference["nba_roster_sha256"] = hashlib.sha256(nba_roster).hexdigest()
        aliases = reviewed_aliases(alias_rows, people, crosswalk) if alias_rows is not None else {}
        if alias_rows is not None:
            source_reference["reviewed_aliases_sha256"] = hashlib.sha256(alias_rows).hexdigest()
        resolve_source = partial(resolve, aliases=aliases, ambiguous_names={
            awards.strict_name(row["player"]) for row in crosswalk if row["status"] == "ambiguous"
        })
    if alias_rows is not None and nba_roster is None:
        raise ValueError("Reviewed identities require the NBA roster crosswalk")
    raw = [dict(row, source_row=index) for index, row in enumerate(awards.parse(body))
           if row["award"] in evaluation.AWARD_START and row["year"] <= through]
    for source, snapshot, parser in (
        ("mvp", nba_mvp, lambda body: award_sources.official_winners(body, through, evaluation.MVP, 1956)),
        ("dpoy", nba_dpoy, lambda body: award_sources.official_winners(body, through, evaluation.DPOY, 1983)),
        ("all_nba", nba_all_nba, lambda body: award_sources.official_teams(body, through)),
        ("all_defense", nba_all_defense, lambda body: award_sources.official_teams(body, through, defensive=True)),
    ):
        if snapshot is not None:
            official.extend(parser(snapshot))
            source_reference[f"nba_{source}_sha256"] = hashlib.sha256(snapshot).hexdigest()
    if official:
        official_slots, reported = defaultdict(set), defaultdict(set)
        for row in official:
            official_slots[row["award"], row["year"]].add(row["name"])
        for row in raw:
            reported[row["award"], row["year"]].add(row["name"])
        for (award, season), names in sorted(official_slots.items()):
            before = {awards.strict_name(name): name for name in sorted(reported[award, season])}
            after = {awards.strict_name(name): name for name in sorted(names)}
            official_audit.append(dict(award=award, season=season,
                                       nba_only="; ".join(after[k] for k in sorted(after.keys() - before.keys())),
                                       hoops_hype_only="; ".join(before[k] for k in sorted(before.keys() - after.keys())),
                                       normalized_agreement=before.keys() == after.keys()))
        raw = [row for row in raw if (row["award"], row["year"]) not in official_slots] + official
    stored, unresolved = resolve_source(people, raw)
    if ballot_dir is not None:
        if nba_mvp is None:
            raise ValueError("MVP ballots require the official NBA winner snapshot")
        winners = [row for row in stored if row["award"] == evaluation.MVP]
        ranks, completed_ballots, ballot_audit = award_sources.load_ballots(
            ballot_dir, through, winners, people, resolve_source
        )
        source_reference["ballot_manifest"] = {
            row["season"]: row["sha256"] for row in ballot_audit if row["sha256"]
        }
    covered, coverage = award_coverage(raw, unresolved, through)
    stat_earnings = defaultdict(lambda: defaultdict(set))
    stat_evidence = defaultdict(list)
    stat_complete = {}
    championship_rows, stat_unresolved = [], []
    leaderboard_rows, leaderboard_missing, leaderboard_audit = [], [], []
    rank_by_player = defaultdict(lambda: defaultdict(dict))
    rank_evidence = defaultdict(list)
    rank_complete = {}
    champion_source = extracted = None
    champion_check, source_overlap = [], []
    if totals is not None:
        # Ranks computed from season totals, not read off a printed table.
        source_reference["season_totals"] = totals["provenance"]
        champion_source, extracted, leaderboard_audit = season_totals.build(
            totals["entries"], through)
        champion_check = season_totals.champion_agreement(champion_source, totals["published"])
        source_overlap = totals["overlap"]
        source_reference["champion_agreement"] = {
            "published": len(champion_check),
            "statistic_agrees": sum(row["statistic_agrees"] for row in champion_check),
        }
    elif guide_text is not None:
        source_reference["nba_guide_text_sha256"] = hashlib.sha256(guide_text).hexdigest()
        champion_source = statistical_sources.guide_champions(guide_text.decode(), through)
        extracted, leaderboard_audit = statistical_sources.guide_leaderboards(
            guide_text.decode(), champion_source)
    if champion_source is not None:
        championship_rows, stat_unresolved = resolve_source(people, champion_source)
        for code, award in (("SCR", statistical_sources.SCORING), ("ARC", statistical_sources.ASSISTS)):
            stat_complete[code] = {row["season"] for row in championship_rows if row["award"] == award}
            for row in championship_rows:
                if row["award"] == award:
                    stat_earnings[row["person_key"]][code].add(row["season"])
                    stat_evidence[row["person_key"]].append(row)
        leaderboard_rows, leaderboard_missing = resolve_source(people, extracted)
        code_by_award = {statistical_sources.SCORING: "SCR", statistical_sources.ASSISTS: "ARC"}
        missing_slots = {(row["award"], row["year"]) for row in leaderboard_missing}
        slot_keys = defaultdict(list)
        for row in leaderboard_rows:
            slot_keys[row["award"], row["year"]].append(row["person_key"])
        collisions = {slot for slot, keys in slot_keys.items() if len(keys) != len(set(keys))}
        title_keys = {(row["award"], row["year"]): row["person_key"] for row in championship_rows}
        first_keys = {(row["award"], row["year"]): row["person_key"] for row in leaderboard_rows
                      if row["source_row"].endswith(":row-1")}
        winner_mismatches = set(slot_keys) - {
            slot for slot, key in first_keys.items() if title_keys.get(slot) == key
        }
        rejected = collisions | winner_mismatches
        for row in leaderboard_audit:
            slot = row["award"], row["season"]
            if slot in collisions:
                row["status"] = "duplicate_resolved_identity"
            elif slot in winner_mismatches:
                row["status"] = "champion_identity_unverified"
            elif slot in missing_slots:
                row["status"] = "partial_identity"
        leaderboard_rows = [row for row in leaderboard_rows
                            if (row["award"], row["year"]) not in rejected]
        for award, code in code_by_award.items():
            rank_complete[code] = {row["season"] for row in leaderboard_audit
                                   if row["award"] == award and row["status"] == "verified"}
        for row in leaderboard_rows:
            key, code = row["person_key"], code_by_award[row["award"]]
            rank_by_player[key][code][row["season"]] = row["rank"]
            rank_evidence[key].append(row)
    source_reference = dict(source_reference, award_sha256=hashlib.sha256(body).hexdigest(),
                            through_season=through, model_version=MODEL)
    identities = sorted(people, key=lambda person: person["person_key"])
    identity_hash = hashlib.sha256(json.dumps(identities, sort_keys=True).encode()).hexdigest()
    implementation = [Path(path).read_bytes() for path in (
        __file__, awards.__file__, definitions.__file__, evaluation.__file__,
        award_sources.__file__, statistical_sources.__file__, season_totals.__file__,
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
        ranked = ranks.get(key, {})
        titles = stat_earnings.get(key, {})
        observed = seasons | {row["season"] for row in evidence} | ranked.keys()
        player_ranks = rank_by_player.get(key, {})
        observed |= set().union(*titles.values(), *player_ranks.values())
        # The archive's first season is not necessarily a debut. Preserve the
        # historical uncertainty, including players with a bio but no games.
        if not seasons or min(observed) <= ARCHIVE_START:
            last_unknown = min(through, ARCHIVE_START - 1) if seasons else through
            possible = observed | set(range(FIRST_SEASON, last_unknown + 1))
        else:
            possible = observed
        voting = dict.fromkeys(completed_ballots & possible)
        voting.update({season: rank for season, (rank, _) in ranked.items()})
        pathways = evaluation.evaluate_player(
            evidence, possible, covered, voting=voting,
            championships={code: (titles.get(code, set()), complete)
                           for code, complete in stat_complete.items()},
            statistical_ranks={code: (player_ranks.get(code, {}), complete)
                               for code, complete in rank_complete.items()},
        )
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
            reference = {"source_award_sha256": source_reference["award_sha256"],
                         "source_rows": [item["source_row"] for item in evidence]}
            if code == "SOV" and nba_mvp is not None:
                reference["official_winners_sha256"] = source_reference["nba_mvp_sha256"]
                reference["ranked_ballots"] = ranked
            reviewed = {str(item["source_row"]): item["identity_source"] for item in evidence
                        if "identity_source" in item}
            if reviewed:
                reference["reviewed_award_identities"] = reviewed
            if code in stat_complete:
                # The statistical evidence names the source it came from:
                # the Guide's pages, or the pinned totals it was computed from.
                for name in ("nba_guide_text_sha256", "season_totals"):
                    if name in source_reference:
                        reference[name] = source_reference[name]
                reference["statistical_championships"] = stat_evidence.get(key, [])
                reference["statistical_leaderboards"] = rank_evidence.get(key, [])
            ref = json.dumps(reference)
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
    available = {"SOV", "CNS", "BAS"} | stat_complete.keys()
    for left, right in combinations(definitions.NORMS, 2):
        either = recipients[left] | recipients[right]
        both = recipients[left] & recipients[right]
        overlap.append(dict(left=left, right=right, intersection=len(both), union=len(either),
                            jaccard=len(both) / len(either) if either and {left, right} <= available else None,
                            gm_with_both=sum(row["research_gm"] and row["person_key"] in both
                                             for row in players)))

    counts = Counter(player["research_qualified_norms"] for player in players)
    summary = dict(
        run_id=run_id, rules=definitions.VERSION, source=source_reference,
        canonical_profiles=len(people), archive_profiles=archive_count,
        leaderboard_complete_seasons={code: len(years) for code, years in rank_complete.items()},
        leaderboard_rows_resolved=len(leaderboard_rows),
        leaderboard_rows_unresolved=len(leaderboard_missing),
        championship_rows_resolved=len(championship_rows),
        championship_rows_unresolved=len(stat_unresolved),
        nba_roster_status=dict(sorted(Counter(row["status"] for row in crosswalk).items())),
        ballot_status=dict(sorted(Counter(row["status"] for row in ballot_audit).items())),
        official_mvp_winner_agreements=sum(row["normalized_agreement"] and row["award"] == evaluation.MVP
                                           for row in official_audit),
        official_award_slot_agreements=sum(row["normalized_agreement"] for row in official_audit),
        profiles_with_archive_games=sum(bool(p["career_seasons"]) for p in people),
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
        ("nba_player_crosswalk.csv", crosswalk), ("nba_award_source_audit.csv", official_audit),
        ("mvp_ballot_coverage.csv", ballot_audit),
        ("reviewed_award_matches.csv", [row for row in stored if "identity_source" in row]),
        ("statistical_champions.csv", championship_rows),
        ("statistical_leaderboards.csv", leaderboard_rows),
        ("statistical_leaderboard_coverage.csv", leaderboard_audit),
        ("unresolved_statistical_leaderboards.csv", leaderboard_missing),
        ("unresolved_statistical_champions.csv", stat_unresolved),
        ("statistical_champion_agreement.csv", champion_check),
        ("season_totals_source_overlap.csv", source_overlap),
        ("player_qualification.csv", [
            dict(person_key=p["person_key"], player=p["player"],
                 observed_career_seasons=" ".join(map(str, p["observed_career_seasons"])),
                 research_qualified_norms=p["research_qualified_norms"], research_gm=p["research_gm"],
                 **{code: result["status"] for code, result in p["norms"].items()}) for p in players
        ]),
    ):
        if rows:
            with (output / filename).open("w", newline="", encoding="utf-8") as file:
                writer = csv.DictWriter(file, fieldnames=list(dict.fromkeys(key for row in rows for key in row)), lineterminator="\n")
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


# The season the committed totals archive ends after, and from which the
# people export carries the seasons instead. One season never comes from
# both sources: see season_totals.combine.
EXPORT_FROM = 2023


def season_totals_input(args):
    """The statistical source, its provenance, and what to check it against."""
    entries = season_totals.read_archive(args.season_totals)
    provenance = {"archive_sha256": hashlib.sha256(args.season_totals.read_bytes()).hexdigest(),
                  "archive_rows": len(entries),
                  "export_from": None}
    overlap = []
    if args.season_totals_from_export:
        export = season_totals.read_export(args.season_totals_from_export)
        overlap = overlap_report(entries, export)
        entries = season_totals.combine(entries, export, boundary=EXPORT_FROM)
        provenance["export_from"] = EXPORT_FROM
        provenance["export_rows"] = sum(1 for row in entries if row["source"] == "export")
    published = []
    if args.published_champions:
        with args.published_champions.open(newline="", encoding="utf-8") as file:
            published = list(csv.DictReader(file))
        provenance["published_champions_sha256"] = hashlib.sha256(
            args.published_champions.read_bytes()).hexdigest()
    return {"entries": entries, "provenance": provenance, "published": published,
            "overlap": overlap}


def overlap_report(archive, export):
    """What the two sources say about the seasons they both carry.

    Per-player totals disagree in thousands of rows, which says only that
    the export's own box-score coverage is thinner than the archive's. The
    row that decides anything is the board: whether the ranked places the
    norms read come out the same either way.
    """
    rows = []
    archive_seasons = season_totals.by_season(archive)
    export_seasons = season_totals.by_season(export)
    for award in (season_totals.SCORING, season_totals.ASSISTS):
        players = season_totals.disagreements(archive, export, award)
        by_year = Counter(row["season"] for row in players)
        for season in sorted(set(archive_seasons) & set(export_seasons)):
            def places(entries):
                return [(row["rank"], awards.strict_name(row["name"]))
                        for row in season_totals.leaderboard(
                            entries, award, season, season_totals.DEPTH[award])]
            from_archive = places(archive_seasons[season])
            from_export = places(export_seasons[season])
            rows.append(dict(season=season, statistic=award,
                             players_disagreeing=by_year.get(season, 0),
                             archive_players=sum(1 for row in archive if row["season"] == season),
                             board_agrees=from_archive == from_export,
                             archive_board="; ".join(name for _, name in from_archive),
                             export_board="; ".join(name for _, name in from_export)))
    return rows


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    identities = parser.add_mutually_exclusive_group(required=True)
    identities.add_argument("--people-export", type=Path)
    identities.add_argument("--archive-db", type=Path)
    parser.add_argument("--awards", type=Path, required=True, help="Saved HoopsHype awards JSON")
    parser.add_argument("--identity-version", required=True, help="Archive snapshot or export commit")
    parser.add_argument("--awards-source", default=awards.AWARDS_URL)
    parser.add_argument("--nba-roster", type=Path, help="Saved nba_api roster data.py")
    parser.add_argument("--nba-mvp", type=Path, help="Saved NBA.com MVP winners article")
    parser.add_argument("--nba-dpoy", type=Path, help="Saved NBA.com DPOY winners article")
    parser.add_argument("--nba-all-nba", type=Path, help="Saved NBA.com All-NBA selections article")
    parser.add_argument("--nba-all-defense", type=Path, help="Saved NBA.com All-Defensive Teams article")
    parser.add_argument("--mvp-ballots", type=Path, help="Directory of season-ending-year HTML files")
    parser.add_argument("--reviewed-aliases", type=Path, help="Reviewed name and season to NBA ID CSV")
    parser.add_argument("--nba-guide", type=Path, help="Official NBA Guide extracted with pdftotext -layout")
    parser.add_argument("--season-totals", type=Path,
                        help="Pinned player season totals CSV; ranks are computed from it "
                             "instead of read off the NBA Guide's printed tables")
    parser.add_argument("--season-totals-from-export", type=Path,
                        help="People export whose seasons continue the totals archive")
    parser.add_argument("--published-champions", type=Path,
                        help="Reviewed NBA Guide champions the computed ones are checked against")
    parser.add_argument("--through", type=int, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--research-db", type=Path, required=True)
    args = parser.parse_args(argv)
    if args.season_totals and args.nba_guide:
        parser.error("Choose one statistical source: computed totals or the printed Guide")
    for dependent, required in (("season_totals_from_export", "season_totals"),
                                ("published_champions", "season_totals")):
        if getattr(args, dependent) and not getattr(args, required):
            parser.error(f"--{dependent.replace('_', '-')} needs --{required.replace('_', '-')}")
    totals = season_totals_input(args) if args.season_totals else None
    people = read_export(args.people_export) if args.people_export else read_archive(args.archive_db)
    with open_ledger(args.research_db) as ledger:
        result = run(people, args.awards.read_bytes(), args.through, {
            "award_source": args.awards_source, "identity_version": args.identity_version,
            "identity_kind": "people_export" if args.people_export else "archive_db",
        }, args.output, ledger,
            nba_roster=args.nba_roster.read_bytes() if args.nba_roster else None,
            nba_mvp=args.nba_mvp.read_bytes() if args.nba_mvp else None,
            nba_dpoy=args.nba_dpoy.read_bytes() if args.nba_dpoy else None,
            nba_all_nba=args.nba_all_nba.read_bytes() if args.nba_all_nba else None,
            nba_all_defense=args.nba_all_defense.read_bytes() if args.nba_all_defense else None,
            ballot_dir=args.mvp_ballots,
            alias_rows=args.reviewed_aliases.read_bytes() if args.reviewed_aliases else None,
            guide_text=args.nba_guide.read_bytes() if args.nba_guide else None,
            totals=totals)
    print(json.dumps({key: result[key] for key in
                      ("canonical_profiles", "award_rows", "resolved_rows", "unresolved_rows",
                       "recipients", "research_gm")}, indent=2))


if __name__ == "__main__":
    main()
