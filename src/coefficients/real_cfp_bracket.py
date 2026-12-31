#!/usr/bin/env python3
"""The bracket the College Football Playoff actually played, from the provider.

Everything else in this directory is the project's MODEL postseason: a field
picked by Elo as a committee stand-in, a bracket nobody played. This module is
the opposite -- it reads the real games out of the archive and reports the real
bracket, which is what the Bracket view shows (owner, 2026-12-31: "I want our
playoff tab to show an accurate bracket to real life").

It invents nothing. Every team, host, score, date and venue here is a row of
`games` or `scheduled_games`, classified as a playoff game by the PROVIDER
(`game_phase = 'cfp'`, set in src/fetch_cfbd_games.py), never by this
project's own selector -- the same rule the Home scoreboard's gold border
follows, and for the same reason: our field can name teams the real playoff
does not contain.

WHAT HAS TO BE DERIVED: the seeds. The archive stores no seed, so they are
recovered from the BRACKET'S OWN SHAPE, with the committee's final ranking used
only to order the four first-round hosts among themselves:

  * The four first-round hosts are seeds 5-8 (in 12-team format), ordered by
    the final CFP ranking. Each pair sums to field_size + byes + 1, so the host's
    seed fixes its visitor's: 5 plays 12, 6 plays 11, 7 plays 10, 8 plays 9.
  * A bye team's seed comes from WHICH first-round winner it met in the
    quarterfinals, read off `select_cfp_field.QUARTERFINALS`: the bye facing
    the 8/9 winner is seed 1, the 7/10 winner seed 2, 6/11 seed 3, 5/12 seed 4.

That is why this does not simply rank the twelve teams by the final poll: in
2024 the CFP still gave the top four seeds to the top four champions, so Boise
State was the 3 seed from #9 in the ranking and poll order would have mis-seeded
eight of the twelve. The shape knows the rule; the ranking does not.

Every derived seed is then CHECKED against the format -- hosts must be the
higher seeds and the quarterfinal pairings must match -- and if a check fails
the games are still reported with `seeding: "unverified"` and no seed numbers.
A wrong seed on a real bracket is worse than no seed.

The four-team era (2014-2023) has no first-round games, so there is no shape to
read: those seasons take seeds straight from the final ranking, and are checked
against the 1v4 / 2v3 semifinal pairing.

Usage:
    python src/coefficients/real_cfp_bracket.py --year 2026
"""
from __future__ import annotations

import argparse
import re
import sqlite3

from select_cfp_field import (  # noqa: E402  (sibling module, added to path by callers)
    BYE_SEEDS,
    FIELD_SIZE,
    FIRST_ROUND_PAIRS,
    QUARTERFINALS,
    load_team_elo,
)

# The provider's own classification of a playoff game, and nothing else.
CFP_PHASE = "cfp"

# Round keys in bracket order, with the label the page shows and how many games
# the round holds in a full 12-team bracket.
ROUNDS = [
    ("first_round", "First Round", 4),
    ("quarterfinal", "Quarterfinals", 4),
    ("semifinal", "Semifinals", 2),
    ("championship", "National Championship", 1),
]
ROUND_LABELS = {key: label for key, label, _ in ROUNDS}
ROUND_ORDER = [key for key, _, _ in ROUNDS]

# How a note names its round. Matched case-insensitively against the note, in
# this order: "College Football Playoff First Round Game", "... Quarterfinal at
# the Vrbo Fiesta Bowl", "ALLSTATE SUGAR BOWL - SEMIFINAL", "CFP NATIONAL
# CHAMPIONSHIP GAME PRES. BY AT&T". Championship first, because a championship
# note never also says "semifinal" but the reverse ordering would let
# "Playoff Semifinal" lose to a looser pattern later.
ROUND_PATTERNS = [
    ("championship", re.compile(r"national championship", re.I)),
    ("first_round", re.compile(r"first round", re.I)),
    ("quarterfinal", re.compile(r"quarterfinal", re.I)),
    ("semifinal", re.compile(r"semifinal", re.I)),
]

PLAYED = """
SELECT g.game_id, g.game_date, h.team_name, a.team_name,
       g.home_score, g.away_score, g.neutral_site, g.notes_text, g.venue_text,
       hm.conference_real, am.conference_real
FROM games g
JOIN teams h ON h.team_id = g.home_team_id
JOIN teams a ON a.team_id = g.away_team_id
LEFT JOIN team_membership_by_season hm
       ON hm.team_id = g.home_team_id AND hm.season_year = g.season_year
LEFT JOIN team_membership_by_season am
       ON am.team_id = g.away_team_id AND am.season_year = g.season_year
WHERE g.season_year = ? AND g.game_phase = ?
ORDER BY g.game_date, g.game_id
"""

SCHEDULED = """
SELECT s.game_id, s.kickoff_utc, h.team_name, a.team_name,
       s.neutral_site, s.notes, s.venue,
       hm.conference_real, am.conference_real
FROM scheduled_games s
JOIN teams h ON h.team_id = s.home_team_id
JOIN teams a ON a.team_id = s.away_team_id
LEFT JOIN team_membership_by_season hm
       ON hm.team_id = s.home_team_id AND hm.season_year = s.season_year
LEFT JOIN team_membership_by_season am
       ON am.team_id = s.away_team_id AND am.season_year = s.season_year
WHERE s.season_year = ? AND s.game_phase = ?
ORDER BY s.kickoff_utc, s.game_id
"""

# Resolved through team_id, not the raw school name: the provider's poll calls
# the team "Miami" where the archive calls it "Miami (FL)", and a name-matched
# ranking left the 2026 bracket's 7 seed unranked and its seeds unverified.
# `school` is the fallback for a row the loader could not resolve.
FINAL_RANKING = """
SELECT p.rank, COALESCE(t.team_name, p.school)
FROM poll_rankings p
LEFT JOIN teams t ON t.team_id = p.team_id
WHERE p.season_year = ? AND p.poll = ? AND p.season_type = ? AND p.week = ?
ORDER BY p.rank
"""

LATEST_RELEASE = """
SELECT season_type, week FROM poll_rankings
WHERE season_year = ? AND poll = ?
ORDER BY CASE season_type WHEN 'postseason' THEN 1 ELSE 0 END DESC, week DESC
LIMIT 1
"""


def _table_exists(conn: sqlite3.Connection, name: str) -> bool:
    return conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (name,)
    ).fetchone() is not None


def final_ranking(conn: sqlite3.Connection, season_year: int) -> dict[str, int]:
    """school -> rank in the last CFP release of the season, the selection ranking.

    The CFP poll is the committee's own ranking, which is the thing the real
    seeds were set from; the AP poll is the fallback for a season the provider
    has no CFP release for. Returns {} when there is neither, which makes the
    seeds unverifiable rather than wrong.
    """
    if not _table_exists(conn, "poll_rankings"):
        return {}
    for poll in ("cfp", "ap"):
        latest = conn.execute(LATEST_RELEASE, (season_year, poll)).fetchone()
        if not latest:
            continue
        rows = conn.execute(
            FINAL_RANKING, (season_year, poll, latest[0], latest[1])).fetchall()
        if rows:
            return {school: rank for rank, school in rows}
    return {}


def round_of(notes: str | None) -> str | None:
    """Which round a game's note names, or None when it names no round.

    Some seasons carry no note at all on a playoff game (2016's two semifinals
    are both NULL), so the caller fills those in from the bracket's shape.
    """
    if not notes:
        return None
    for key, pattern in ROUND_PATTERNS:
        if pattern.search(notes):
            return key
    return None


def load_games(conn: sqlite3.Connection, season_year: int) -> list[dict]:
    """Every real playoff game of the season, played and scheduled, in order.

    A game lives in `scheduled_games` until the provider reports it final and in
    `games` afterwards, so both tables are read -- without the second, a bracket
    stops at the last completed round and the games still to come vanish.
    """
    games: list[dict] = []
    for (gid, date, home, away, hs, as_, neutral, notes, venue,
         hconf, aconf) in conn.execute(PLAYED, (season_year, CFP_PHASE)):
        played = hs is not None and as_ is not None
        games.append({
            "game_id": gid, "date": date, "home": home, "away": away,
            "home_conf": hconf or "", "away_conf": aconf or "",
            "home_score": hs, "away_score": as_,
            "winner": (home if hs > as_ else away) if played and hs != as_ else None,
            "completed": played,
            "kickoff_utc": None,
            "neutral_site": bool(neutral), "notes": notes or "", "venue": venue or "",
            "round": round_of(notes),
        })
    scheduled_ids = set()
    if _table_exists(conn, "scheduled_games"):
        for (gid, kickoff, home, away, neutral, notes, venue,
             hconf, aconf) in conn.execute(SCHEDULED, (season_year, CFP_PHASE)):
            scheduled_ids.add(gid)
            games.append({
                "game_id": gid, "date": (kickoff or "")[:10], "home": home, "away": away,
                "home_conf": hconf or "", "away_conf": aconf or "",
                "home_score": None, "away_score": None, "winner": None,
                "completed": False,
                "kickoff_utc": kickoff or None,
                "neutral_site": bool(neutral), "notes": notes or "", "venue": venue or "",
                "round": round_of(notes),
            })
    # A game can briefly sit in both tables: the played row is the real one.
    seen: dict[int, dict] = {}
    for g in games:
        if g["game_id"] in seen and not g["completed"]:
            continue
        seen[g["game_id"]] = g
    return sorted(seen.values(), key=lambda g: (g["date"] or "", g["game_id"]))


def classify_rounds(games: list[dict]) -> None:
    """Fill in the round of any game whose note did not name one, in place.

    The only shape this can be sure about is the four-team era: three games,
    none of them labelled a first round or a quarterfinal, so the last one is
    the championship and the others are semifinals. Anything else keeps a round
    of None and is reported under "Other playoff games" rather than guessed into
    a bracket slot.
    """
    unlabelled = [g for g in games if g["round"] is None]
    if not unlabelled:
        return
    labelled = {g["round"] for g in games if g["round"]}
    if len(games) <= 3 and not (labelled & {"first_round", "quarterfinal"}):
        for i, g in enumerate(games):
            if g["round"] is None:
                g["round"] = "championship" if i == len(games) - 1 else "semifinal"


def _seed_twelve(games_by_round: dict[str, list[dict]],
                 ranking: dict[str, int]) -> tuple[dict[str, int], list[str]]:
    """Seeds for a 12-team bracket, from its shape. (seeds, problems)."""
    problems: list[str] = []
    first = games_by_round.get("first_round", [])
    if len(first) != len(FIRST_ROUND_PAIRS):
        return {}, [f"{len(first)} first-round games, expected {len(FIRST_ROUND_PAIRS)}"]

    # Hosts are the top of the bottom half -- seeds 5-8 under a four-seed bye --
    # and the ranking only has to order those four among themselves.
    unranked = len(ranking) + 1
    hosts = sorted((g["home"] for g in first), key=lambda t: (ranking.get(t, unranked), t))
    missing = [t for t in hosts if t not in ranking]
    if missing:
        problems.append("no final ranking for " + ", ".join(sorted(missing)))

    seeds: dict[str, int] = {}
    pair_of: dict[str, tuple[int, int]] = {}
    for offset, host in enumerate(hosts):
        high, low = FIRST_ROUND_PAIRS[offset]
        game = next(g for g in first if g["home"] == host)
        seeds[host] = high
        seeds[game["away"]] = low
        pair_of[host] = (high, low)
        pair_of[game["away"]] = (high, low)

    # A bye's seed is which first-round winner it drew, which the format fixes.
    bye_of_pair = {tuple(pair): bye for bye, pair in QUARTERFINALS}
    for game in games_by_round.get("quarterfinal", []):
        sides = [game["home"], game["away"]]
        byes = [t for t in sides if t not in seeds]
        feeders = [t for t in sides if t in pair_of]
        if len(byes) != 1 or len(feeders) != 1:
            problems.append(
                f"quarterfinal {game['away']} vs {game['home']} does not pair one bye "
                "with one first-round team")
            continue
        seeds[byes[0]] = bye_of_pair[pair_of[feeders[0]]]
    return seeds, problems


def _seed_four(games_by_round: dict[str, list[dict]],
               ranking: dict[str, int]) -> tuple[dict[str, int], list[str]]:
    """Seeds for the four-team era: straight off the final ranking."""
    semis = games_by_round.get("semifinal", [])
    teams = sorted({t for g in semis for t in (g["home"], g["away"])})
    if len(teams) != 4:
        return {}, [f"{len(teams)} semifinalists, expected 4"]
    missing = [t for t in teams if t not in ranking]
    if missing:
        return {}, ["no final ranking for " + ", ".join(missing)]
    order = sorted(teams, key=lambda t: ranking[t])
    return {t: i + 1 for i, t in enumerate(order)}, []


def verify_seeds(games_by_round: dict[str, list[dict]], seeds: dict[str, int],
                 field_size: int, ranking: dict[str, int] | None = None) -> list[str]:
    """Every way the derived seeds can contradict the format they came from."""
    problems: list[str] = []
    if field_size == FIELD_SIZE:
        # Below the byes, the seeds ARE the ranking's order, under both the 2024
        # rule and the straight seeding that replaced it: only the top four were
        # ever reshuffled for the champions. So a visitor's seed -- which the
        # pairing rule hands it rather than the ranking -- is checked here, and
        # that is the one thing the pairings alone cannot catch.
        if ranking:
            unranked = len(ranking) + 1
            below = sorted((s, t) for t, s in seeds.items() if s > BYE_SEEDS)
            by_rank = sorted((ranking.get(t, unranked), s, t) for s, t in below)
            if [t for _, _, t in by_rank] != [t for _, t in below]:
                problems.append("seeds below the byes are not in the final ranking's order")
        expected_pairs = {frozenset(p) for p in FIRST_ROUND_PAIRS}
        seen = set()
        for g in games_by_round.get("first_round", []):
            hs, as_ = seeds.get(g["home"]), seeds.get(g["away"])
            if hs is None or as_ is None:
                problems.append(f"unseeded first-round game {g['away']} at {g['home']}")
                continue
            if hs > as_:
                problems.append(f"seed {hs} {g['home']} hosts the higher seed {as_} {g['away']}")
            seen.add(frozenset((hs, as_)))
        if seen and seen != expected_pairs:
            problems.append("first-round pairings do not match the format")
        bye_seeds = {bye for bye, _ in QUARTERFINALS}
        quarters = games_by_round.get("quarterfinal", [])
        if quarters:
            drawn = {seeds[t] for g in quarters for t in (g["home"], g["away"])
                     if seeds.get(t) in bye_seeds}
            if drawn and drawn != bye_seeds:
                problems.append("the byes are not seeds " +
                                "/".join(str(s) for s in sorted(bye_seeds)))
    else:
        for g in games_by_round.get("semifinal", []):
            hs, as_ = seeds.get(g["home"]), seeds.get(g["away"])
            if hs is None or as_ is None or hs + as_ != 5:
                problems.append(
                    f"semifinal {g['away']} vs {g['home']} is not a 1v4 or 2v3 pairing")
    return problems


def build(conn: sqlite3.Connection, season_year: int,
          ranking_elo: dict[str, float] | None = None) -> dict | None:
    """The real bracket for one season, or None when the provider has no playoff.

    `ranking_elo` is the same rating the model bracket seeds by, passed in so
    the page can draw a win chance on a game that has not been played yet. It is
    DISPLAY only here: no rating decides anything about this bracket.
    """
    games = load_games(conn, season_year)
    if not games:
        return None
    classify_rounds(games)
    # The BCS era (2006-2013) stores its title game with the same phase, one
    # game a season. One game is not a bracket, and the Bracket view keeps the
    # model's own for those seasons rather than drawing a single card as a
    # playoff.
    rounds_held = [g["round"] for g in games]
    if not rounds_held.count("semifinal") >= 2 and "first_round" not in rounds_held:
        return None
    elo = ranking_elo if ranking_elo is not None else load_team_elo(conn, season_year)

    by_round: dict[str, list[dict]] = {}
    for g in games:
        by_round.setdefault(g["round"] or "other", []).append(g)

    has_first_round = bool(by_round.get("first_round"))
    field_size = FIELD_SIZE if has_first_round else 4
    ranking = final_ranking(conn, season_year)
    seeds, problems = (_seed_twelve(by_round, ranking) if has_first_round
                       else _seed_four(by_round, ranking))
    problems = problems + (verify_seeds(by_round, seeds, field_size, ranking)
                           if seeds else [])
    verified = bool(seeds) and not problems
    if not verified:
        seeds = {}

    teams = {t for g in games for t in (g["home"], g["away"])}
    conf_of = {}
    for g in games:
        conf_of.setdefault(g["home"], g["home_conf"])
        conf_of.setdefault(g["away"], g["away_conf"])

    for g in games:
        g["home_seed"] = seeds.get(g["home"])
        g["away_seed"] = seeds.get(g["away"])
        g["home_rating"] = round(elo[g["home"]], 1) if g["home"] in elo else None
        g["away_rating"] = round(elo[g["away"]], 1) if g["away"] in elo else None
        g["label"] = ROUND_LABELS.get(g["round"], "Playoff")
        g.pop("round_label", None)

    title = by_round.get("championship", [])
    champion = title[0]["winner"] if len(title) == 1 else None

    rounds = []
    for key, label, expected in ROUNDS:
        in_round = by_round.get(key, [])
        if not in_round and not (has_first_round or key in ("semifinal", "championship")):
            continue
        if not in_round and not any(by_round.get(k) for k in ROUND_ORDER):
            continue
        rounds.append({
            "round": key, "label": label,
            "expected": expected if field_size == FIELD_SIZE else
                        {"semifinal": 2, "championship": 1}.get(key, 0),
            "games": in_round,
        })
    rounds = [r for r in rounds if r["expected"] or r["games"]]
    other = by_round.get("other", [])
    if other:
        rounds.append({"round": "other", "label": "Other playoff games",
                       "expected": 0, "games": other})

    return {
        "season": season_year,
        "source": "provider",
        "field_size": field_size,
        "seeding": "verified" if verified else "unverified",
        "seed_notes": problems,
        "seeds": [
            {"seed": seed, "team": team, "conference": conf_of.get(team, "")}
            for team, seed in sorted(seeds.items(), key=lambda kv: kv[1])
        ],
        "teams": sorted(teams),
        "rounds": rounds,
        "champion": champion,
        "games_played": sum(1 for g in games if g["completed"]),
        "games_total": len(games),
    }


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--db", default="db/league.db")
    p.add_argument("--year", type=int, required=True)
    args = p.parse_args()

    conn = sqlite3.connect(args.db)
    bracket = build(conn, args.year)
    conn.close()
    if bracket is None:
        print(f"{args.year}: the archive holds no playoff games for this season.")
        return

    print(f"=== {args.year} College Football Playoff, as played "
          f"({bracket['games_played']}/{bracket['games_total']} games) ===")
    print(f"    seeds: {bracket['seeding']}"
          + ("".join("\n      - " + n for n in bracket["seed_notes"])
             if bracket["seed_notes"] else ""))
    if bracket["seeds"]:
        print("    " + ", ".join(f"({q['seed']}) {q['team']}" for q in bracket["seeds"]))
    for rnd in bracket["rounds"]:
        print(f"\n{rnd['label']} ({len(rnd['games'])}/{rnd['expected'] or len(rnd['games'])})")
        for g in rnd["games"]:
            seed = lambda s: f"({s}) " if s else ""  # noqa: E731
            if g["completed"]:
                line = (f"{seed(g['away_seed'])}{g['away']} {g['away_score']} - "
                        f"{g['home_score']} {seed(g['home_seed'])}{g['home']}")
            else:
                line = (f"{seed(g['away_seed'])}{g['away']} "
                        f"{'vs' if g['neutral_site'] else 'at'} "
                        f"{seed(g['home_seed'])}{g['home']}")
            print(f"  {g['date']}  {line}"
                  + (f"   [{g['venue']}]" if g["venue"] else "")
                  + (f"   winner: {g['winner']}" if g["winner"] else ""))
    print(f"\nChampion: {bracket['champion'] or 'not decided'}")


if __name__ == "__main__":
    main()
