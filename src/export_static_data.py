#!/usr/bin/env python3
"""
Per-season game files + search index (data foundation step).

The foundation the Games section, game pages and global search build on:

  ui/data/games/<season>.js   every game of one season, completed AND scheduled,
                              oldest first, loaded only when that season is needed
  ui/data/elo_timeline/<season>.js  the Elo table as it stood after every week of
                              one season, with movement (P1-05/06)
  ui/data/search_index.js     teams (+ aliases), seasons and every game, compactly,
                              loaded on the first search
  ui/data/static_manifest.json  seasons, counts and content versions; embedded in
                              dashboard.html so the page knows what exists without
                              downloading it

Files are `window.__CFB__...=` scripts rather than bare JSON for the same reason as
the team-page shards: browsers block fetch() of local JSON when dashboard.html is opened
from disk, but a <script src> still works there and on GitHub Pages.

Every value is copied from an authoritative table; nothing is recomputed:
  completed games  pregame Elo, pregame expectation (home field included, exactly as
                   the Elo engine predicted), postgame Elo and change: elo_game_history.
                   Game CoE: hybrid_game_ratings (CoE 2.0; null before it exists).
  scheduled games  current ratings and prediction from predict_upcoming.build_upcoming
                   (the engine's own functions). No score, no postgame Elo, no Game CoE
                   -- a scheduled game can't have them.
`date` is the database's game_date (the UTC date of CFBD's start time, which also
orders games for Elo and is never changed here). `kickoff_utc` is CFBD's full start
time -- for scheduled games always, for completed games once fetch_kickoffs.py has
been run -- and `time_tbd` marks a placeholder clock time. Pages show the date as
US Eastern from kickoff_utc when it exists (so a late Saturday game reads Saturday),
otherwise `date`.
"""
from __future__ import annotations

import argparse
import ast
import hashlib
import json
import shutil
import sqlite3
import sys
from collections import defaultdict
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from accuracy import build_accuracy  # noqa: E402
from measure_vs_market import build_report as build_market_report  # noqa: E402
from coverage import build_coverage  # noqa: E402
from elo_timeline import (build_timeline, poll_archive, poll_first_seasons,  # noqa: E402
                          poll_only_seasons)
from build_schedule_strength import build_season as build_schedule_season  # noqa: E402
from build_adjusted_stats import build_season as build_adjusted_season  # noqa: E402
from build_awards_payload import build_payload as build_awards_payload  # noqa: E402
from export_people_boards import build as build_people_boards  # noqa: E402
from export_recruiting import build_classes as build_recruiting_classes  # noqa: E402
from export_recruiting import build_signees as build_recruiting_signees  # noqa: E402
import player_archive  # noqa: E402
from export_people_pages import export as export_people  # noqa: E402
from export_team_pages import (  # noqa: E402
    build_team_pages, load_national_champions, write_team_pages)
from predict_upcoming import build_upcoming, elo_config  # noqa: E402

REPO = Path(__file__).resolve().parent.parent
OUT_DIR = REPO / "ui" / "data"
PHASE_CODE = {"regular": 0, "bowl": 1, "cfp": 2}
FIELDS = ["game_id", "week", "date", "kickoff_utc", "completed", "phase", "neutral", "ot",
          "home_id", "away_id", "home_score", "away_score",
          "home_pre_elo", "away_pre_elo", "p_home", "home_post_elo", "away_post_elo", "home_elo_change",
          "home_game_coe", "away_game_coe", "home_provisional", "away_provisional",
          "time_tbd", "stadium_id", "stadium"]  # append-only; older field positions never move
SEARCH_GAME_FIELDS = ["game_id", "season", "home_id", "away_id", "date", "home_score", "away_score", "completed"]

# Game pages (Milestone C). Loaded only when a game page opens.
DETAIL_FIELDS = ["game_id",
                 "home_elo_z", "home_coe_z", "home_hybrid_rating", "home_hybrid_p", "home_result",
                 "away_elo_z", "away_coe_z", "away_hybrid_rating", "away_hybrid_p", "away_result",
                 # xSRDiff performance layer (EXP-03), appended LAST so existing
                 # positions never move. Null where the game has no per-game
                 # Success Rate -- never 0, which would be a real claim.
                 "home_success_rate", "home_sr_diff", "home_xsr_diff", "home_sr_plus",
                 "away_success_rate", "away_sr_diff", "away_xsr_diff", "away_sr_plus",
                 "performance_model",
                 # Per-period scores as "7-10-3-14", appended LAST so existing
                 # positions never move. Null for a season fetched before the
                 # games fetcher kept them.
                 "home_line_scores", "away_line_scores",
                 # CFBD's per-game efficiency (game_team_advanced), appended LAST
                 # so existing positions never move. Each side carries its OWN
                 # OFFENSE only: in all 22,500 games of the 2001-2026 archive a
                 # team's def_* columns are its opponent's off_* columns exactly,
                 # so storing both would be the same numbers twice. Garbage time
                 # is excluded by the provider, so `plays` is smaller than the
                 # game's real play count and is shown as the sample these three
                 # averages rest on. Null before 2001, never 0.
                 "home_plays", "home_ppa", "home_explosiveness",
                 "away_plays", "away_ppa", "away_explosiveness"]
SERIES_FIELDS = ["game_id", "season", "date", "kickoff_utc", "home_id", "away_id", "home_score", "away_score",
                 "p_home", "home_elo_change", "home_pre_elo", "away_pre_elo", "phase", "neutral", "ot"]
SERIES_SHARDS = 32


def series_shard(a: int, b: int) -> int:
    """Which series file holds a team pair. ui/dashboard_shell.html computes the same thing."""
    lo, hi = sorted((int(a), int(b)))
    return (lo * 131 + hi) % SERIES_SHARDS


def kickoff_map(conn: sqlite3.Connection) -> dict:
    """{game_id: (kickoff_utc or None, time_tbd)}. Date-only seasons yield (None, 1): their
    midnight-UTC stamp is not a time (see sql/kickoff_tables.sql). Shared by every export."""
    if not conn.execute("SELECT 1 FROM sqlite_master WHERE name='game_kickoffs'").fetchone():
        return {}
    cols = {r[1] for r in conn.execute("PRAGMA table_info(game_kickoffs)")}
    return {g: ((None, 1) if d else (k, tbd)) for g, k, tbd, d in conn.execute(
        "SELECT game_id, kickoff_utc, time_tbd, " + ("date_only" if "date_only" in cols else "0") + " FROM game_kickoffs")}


def _r(v, nd):
    return None if v is None else round(v, nd)


def stadium_map(conn: sqlite3.Connection, table: str) -> dict:
    """Game ID -> resolved physical venue. Never infer from a home team here."""
    if not conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='stadiums'").fetchone():
        return {}
    if "stadium_id" not in {r[1] for r in conn.execute(f"PRAGMA table_info({table})")}:
        return {}
    return {gid: (sid, name) for gid, sid, name in conn.execute(
        f"SELECT g.game_id, g.stadium_id, s.stadium_name FROM {table} g "
        "LEFT JOIN stadiums s ON s.stadium_id = g.stadium_id")}


def build_season_payloads(conn: sqlite3.Connection, upcoming: dict) -> dict:
    """{season: payload}. Pure with respect to the database contents + the upcoming export."""
    elo = {(g, t): (pre, exp, chg, post) for g, t, pre, exp, chg, post in conn.execute(
        "SELECT game_id, team_id, pregame_elo, elo_expectation, elo_change, postgame_elo FROM elo_game_history")}
    has_hybrid = conn.execute("SELECT 1 FROM sqlite_master WHERE name='hybrid_game_ratings'").fetchone()
    coe = {(g, t): c for g, t, c in conn.execute("SELECT game_id, team_id, game_coe FROM hybrid_game_ratings")} \
        if has_hybrid else {}
    kickoff = kickoff_map(conn)
    final_stadiums = stadium_map(conn, "games")
    scheduled_stadiums = stadium_map(conn, "scheduled_games") if conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='scheduled_games'").fetchone() else {}
    rows = defaultdict(list)

    for (gid, season, week, date, home, away, hs, as_, neutral, ot, phase) in conn.execute(
            """SELECT game_id, season_year, week, game_date, home_team_id, away_team_id, home_score, away_score,
                      neutral_site, went_ot, game_phase FROM games WHERE home_score IS NOT NULL"""):
        he, ae = elo.get((gid, home)), elo.get((gid, away))
        ko, ko_tbd = kickoff.get(gid, (None, None))                 # display only; null when not fetched
        sid, stadium = final_stadiums.get(gid, (None, None))
        rows[season].append([
            gid, week, str(date)[:10], ko, 1, PHASE_CODE.get(phase, 0), int(bool(neutral)), int(bool(ot)),
            home, away, hs, as_,
            _r(he[0], 1) if he else None, _r(ae[0], 1) if ae else None, _r(he[1], 4) if he else None,
            _r(he[3], 1) if he else None, _r(ae[3], 1) if ae else None, _r(he[2], 2) if he else None,
            _r(coe.get((gid, home)), 3), _r(coe.get((gid, away)), 3), 0, 0, ko_tbd, sid, stadium])

    for g in upcoming.get("games", []):
        gid, season, week, kickoff, _tbd, home, away, neutral, phase, h_elo, a_elo, p, h_prov, a_prov = g[:14]
        sid, stadium = scheduled_stadiums.get(gid, (None, None))
        rows[season].append([
            gid, week, (kickoff or "1900-01-01")[:10], kickoff, 0, phase, neutral, 0, home, away, None, None,
            h_elo, a_elo, p, None, None, None, None, None, h_prov, a_prov, int(bool(_tbd)), sid, stadium])

    conf = defaultdict(dict)
    for tid, season, c in conn.execute("SELECT team_id, season_year, conference_real FROM team_membership_by_season"):
        conf[season][str(tid)] = c

    payloads = {}
    for season, rs in rows.items():
        rs.sort(key=lambda r: (r[2], r[3] or "", r[0]))            # date, kickoff, game_id
        teams = {str(t) for r in rs for t in (r[8], r[9])}
        payloads[season] = {"season": season, "fields": FIELDS,
                            "phase_codes": {v: k for k, v in PHASE_CODE.items()},
                            "game_coe_model": "CoE 2.0 (hybrid)",
                            "conferences": {t: conf[season].get(t) for t in sorted(teams, key=int)},
                            "games": rs}
    return payloads


def _efficiency(row) -> tuple:
    """One side's (plays, PPA, explosiveness), rounded for the wire.

    `plays` is a count and stays an integer; the two averages keep three
    decimals, which is finer than anything the page prints and leaves room for
    a reader who sorts on them. A side with no row yields three nulls -- never
    zeros, which would claim the offence ran no plays and gained nothing.
    """
    if not row:
        return (None, None, None)
    plays, ppa, expl = row
    return (None if plays is None else int(plays),
            None if ppa is None else round(ppa, 3),
            None if expl is None else round(expl, 3))


def build_game_details(conn: sqlite3.Connection) -> dict:
    """
    {season: payload} of each completed game's stored CoE 2.0 inputs, per side: the Elo and
    frozen 5-yr CoE z-scores, the hybrid rating, the hybrid expectation P (home field
    included, exactly as the model used it) and the result type. Copied from
    hybrid_game_ratings; the page shows the formula with these numbers, it never recomputes.
    """
    if not conn.execute("SELECT 1 FROM sqlite_master WHERE name='hybrid_game_ratings'").fetchone():
        return {}
    side = {(g, t): (ez, cz, hr, p, rt) for g, t, ez, cz, hr, p, rt in conn.execute(
        "SELECT game_id, team_id, elo_z, coe_z, hybrid_rating, hybrid_expectation, result_type FROM hybrid_game_ratings")}
    # The Elo engine's own stored performance-layer values (src/srdiff.py). Copied,
    # never recomputed here -- and never recomputed in the browser either.
    elo_cols = {r[1] for r in conn.execute("PRAGMA table_info(elo_game_history)")}
    sr_side = {}
    if {"sr_diff", "xsr_diff", "sr_plus", "performance_model"} <= elo_cols:
        sr_side = {(g, t): (sr, d, x, plus, model) for g, t, sr, d, x, plus, model in conn.execute(
            "SELECT game_id, team_id, success_rate_team, sr_diff, xsr_diff, sr_plus, performance_model "
            "FROM elo_game_history")}
    # Per-game efficiency, each team's own offence. A game whose row is missing
    # for one side keeps the other side's numbers rather than dropping both: the
    # columns are independent measurements of two offences, not a pair.
    eff = {}
    if conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' "
                    "AND name='game_team_advanced'").fetchone():
        eff = {(g, t): (plays, ppa, expl) for g, t, plays, ppa, expl in conn.execute(
            "SELECT game_id, team_id, off_plays, off_ppa, off_explosiveness "
            "FROM game_team_advanced")}
    game_cols = {r[1] for r in conn.execute("PRAGMA table_info(games)")}
    lines = {}
    if {"home_line_scores", "away_line_scores"} <= game_cols:
        lines = {g: (h, a) for g, h, a in conn.execute(
            "SELECT game_id, home_line_scores, away_line_scores FROM games")}
    cfg = json.loads((REPO / "config" / "model_config.json").read_text(encoding="utf-8"))
    params = {k: v for sec in ("coe", "hybrid") for k, v in cfg.get(sec, {}).items() if not k.startswith("_")}
    out = defaultdict(list)
    for gid, season, home, away in conn.execute(
            "SELECT game_id, season_year, home_team_id, away_team_id FROM games WHERE home_score IS NOT NULL"):
        h, a = side.get((gid, home)), side.get((gid, away))
        if not h or not a:
            continue                                     # e.g. the 1980-84 bootstrap: no CoE 2.0 yet
        r = lambda v: None if v is None else round(v, 4)
        hs_sr = sr_side.get((gid, home), (None, None, None, None, None))
        as_sr = sr_side.get((gid, away), (None, None, None, None, None))
        out[season].append([gid, r(h[0]), r(h[1]), r(h[2]), r(h[3]), h[4], r(a[0]), r(a[1]), r(a[2]), r(a[3]), a[4],
                            r(hs_sr[0]), r(hs_sr[1]), r(hs_sr[2]), r(hs_sr[3]),
                            r(as_sr[0]), r(as_sr[1]), r(as_sr[2]), r(as_sr[3]),
                            hs_sr[4] or as_sr[4],
                            *lines.get(gid, (None, None)),
                            *_efficiency(eff.get((gid, home))),
                            *_efficiency(eff.get((gid, away)))])
    return {s: {"season": s, "fields": DETAIL_FIELDS, "params": params, "games": rows} for s, rows in out.items()}


def build_series(payloads: dict) -> dict:
    """{shard: {"lo-hi": [meeting rows, oldest first]}} over every completed game in the season files."""
    i = {f: n for n, f in enumerate(FIELDS)}
    shards = defaultdict(lambda: defaultdict(list))
    for season in sorted(payloads):
        for r in payloads[season]["games"]:
            if not r[i["completed"]]:
                continue
            h, a = r[i["home_id"]], r[i["away_id"]]
            lo, hi = sorted((h, a))
            shards[series_shard(h, a)][f"{lo}-{hi}"].append(
                [r[i["game_id"]], season] + [r[i[f]] for f in SERIES_FIELDS[2:]])
    return {k: {"shard": k, "fields": SERIES_FIELDS, "pairs": dict(v)} for k, v in shards.items()}


def _code_constants(path: Path, names: list) -> dict:
    """Values of simple NAME = <literal> assignments anywhere in a module, read from its syntax
    tree (never imported, never hand-copied) -- so the methodology page shows what the code uses."""
    out = {}
    for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
        if isinstance(node, ast.Assign) and len(node.targets) == 1 and isinstance(node.targets[0], ast.Name):
            name = node.targets[0].id
            if name in names and name not in out:
                try:
                    out[name] = ast.literal_eval(node.value)
                except ValueError:
                    pass
    return out


def _argparse_default(path: Path, flag: str):
    for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
        if isinstance(node, ast.Call) and node.args and isinstance(node.args[0], ast.Constant) and node.args[0].value == flag:
            for kw in node.keywords:
                if kw.arg == "default":
                    return ast.literal_eval(kw.value)
    return None


def model_params() -> dict:
    """The live parameters behind every number on the site, for the methodology page."""
    cfg = json.loads((REPO / "config" / "model_config.json").read_text(encoding="utf-8"))
    clean = lambda d: {k: v for k, v in (d or {}).items() if not k.startswith("_")}
    v1_path = REPO / "src" / "build_coefficients.py"
    v1 = _code_constants(v1_path, ["ITERATIONS", "PHASE_WEIGHTS", "ROLLING_YEARS", "USE_WITHIN_WINDOW_DECAY",
                                   "WITHIN_WINDOW_DECAY_BASE", "CONFIDENCE_GAMES", "LOSS_PENALTY"])
    v1["PRIOR_REGRESSION"] = _argparse_default(v1_path, "--prior-regression")
    # The 12-team CFP format's own constants, read from the selector rather
    # than retyped here. This replaced "playoff_bids", a conference-rank bid
    # table that only the invented 24-team model ever had.
    playoff = _code_constants(REPO / "src" / "coefficients" / "select_cfp_field.py",
                             ["FIELD_SIZE", "AUTO_BIDS", "BYE_SEEDS", "FIRST_ROUND_PAIRS",
                              "RANKING_LABEL", "RANKING_NOTE"])
    return {"elo": clean(cfg.get("elo")), "hybrid": clean(cfg.get("hybrid")), "coe2": clean(cfg.get("coe")),
            "coe_v1": v1, "playoff_format": playoff,
            # The live scorebug's in-game win chance (src/win_probability.py).
            # Shipped rather than hardcoded in the page for the same reason as
            # every other model constant here: a fitted value that also lives
            # in the JavaScript drifts from the fit the first time either moves.
            "live_win_probability": clean(cfg.get("live_win_probability")),
            # EXP-03: which performance multiplier the ratings on this page were built with.
            "performance": clean(cfg.get("performance"))}


# How people actually type a conference. Canonical name -> the other names that should
# find it; the conference itself is always matched by its own name and slug, so these are
# only the shorthands that are not substrings of it. Every key is checked against the
# database by tests/test_static_assets.py, so a renamed conference cannot leave a dead alias.
CONFERENCE_ALIASES = {
    "American Athletic": ["AAC", "The American", "American"],
    "Big Ten": ["B1G", "Big 10"],
    "Conference USA": ["C-USA", "CUSA"],
    "FBS Independents": ["Independents", "Independent"],
    "Mid-American": ["MAC"],
    "Mountain West": ["MWC", "Mountain West Conference"],
    "Pac-10": ["Pacific-10", "PAC 10"],
    "Pac-12": ["Pacific-12", "PAC 12"],
    "Southern": ["SoCon"],
    "Southwest": ["SWC", "Southwest Conference"],
    "Western Athletic": ["WAC"],
}


def build_conference_search_rows(conn: sqlite3.Connection) -> list:
    """
    [[slug, name, [aliases]], ...] for every conference that ever had members, so the
    header search can reach a conference page the same way it reaches a team page.
    Season coverage is not repeated here: the dashboard already knows it from the
    embedded conference ratings.
    """
    from export_dashboard_data import slugify
    names = sorted(r[0] for r in conn.execute(
        "SELECT DISTINCT conference_real FROM team_membership_by_season WHERE conference_real IS NOT NULL"))
    return [[slugify(n), n, CONFERENCE_ALIASES.get(n, [])] for n in names]


def team_alias_map(conn: sqlite3.Connection) -> dict:
    """CFBD's name for a team -> the one this database uses.

    The box-score archive carries the feed's own team names, and for six teams
    those differ from the canonical name every page is keyed on: UL Monroe is
    ULM here, San José State is San Jose State, App State is Appalachian State,
    Florida Atlantic is FAU, Florida International is FIU, and plain Miami is
    Miami (FL) -- while "Miami (OH)" matches already, which is why the feed's
    bare "Miami" cannot simply be left alone.

    The project already knows all six: they are rows in `team_aliases`. Nothing
    was consulting them here, so a game page could not find those teams' rosters
    and not one of their player lines linked to a person, in any season. A
    canonical name is never overwritten, so an alias that collides with a real
    team's name cannot rename it.
    """
    known = {row[0] for row in conn.execute("SELECT team_name FROM teams")}
    return {alias: canonical
            for alias, canonical in conn.execute(
                "SELECT alias, team_name FROM team_aliases")
            if alias not in known and canonical in known}


def canonical_box_score_teams(archive: dict, aliases: dict) -> dict:
    """The archive with each team side renamed to this database's name for it."""
    if not aliases:
        return archive
    renamed = {}
    for game_id, sides in archive.items():
        if not isinstance(sides, list):
            renamed[game_id] = sides
            continue
        fixed = []
        for side in sides:
            name = isinstance(side, dict) and side.get("name")
            canonical = aliases.get(name) if isinstance(name, str) else None
            fixed.append({**side, "name": canonical} if canonical else side)
        renamed[game_id] = fixed
    return renamed


def build_search_index(conn: sqlite3.Connection, payloads: dict) -> dict:
    names = dict(conn.execute("SELECT team_id, team_name FROM teams"))
    aliases = defaultdict(list)
    for alias, canonical in conn.execute("SELECT alias, team_name FROM team_aliases ORDER BY alias"):
        tid = next((t for t, n in names.items() if n == canonical), None)
        if tid is not None:
            aliases[tid].append(alias)
    from export_dashboard_data import slugify
    teams = [[tid, name, slugify(name), aliases.get(tid, [])] for tid, name in sorted(names.items(), key=lambda x: x[1])]
    from team_identity import registry
    reviewed = {row['canonical_name']: row['aliases'] for row in registry()[0]}
    for team in teams:
        team[3] = sorted(set(team[3]) | set(reviewed.get(team[1], [])))
    games = [[r[0], season, r[8], r[9], r[2], r[10], r[11], r[4]]
             for season in sorted(payloads) for r in payloads[season]["games"]]
    return {"teams": teams, "seasons": sorted(payloads), "game_fields": SEARCH_GAME_FIELDS, "games": games,
            "conferences": build_conference_search_rows(conn)}


def build_stadium_payload(conn: sqlite3.Connection, payloads: dict) -> dict:
    """Verified venue metadata and a small, linked selection of games at each physical site."""
    if not conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='stadiums'").fetchone():
        return {"stadiums": []}
    hosts = defaultdict(list)
    current_season = max(payloads) if payloads else None
    for sid, tid, name in conn.execute("""SELECT ts.stadium_id,t.team_id,t.team_name
        FROM team_stadiums ts JOIN teams t ON t.team_id=ts.team_id
        WHERE ts.start_season<=? AND (ts.end_season IS NULL OR ts.end_season>=?)
          AND ts.is_primary=1 ORDER BY t.team_name""", (current_season, current_season)):
        hosts[sid].append({"id": tid, "name": name})
    by_stadium = defaultdict(list)
    ix = {f: i for i, f in enumerate(FIELDS)}
    for season, p in payloads.items():
        for r in p["games"]:
            sid = r[ix["stadium_id"]]
            if sid is not None:
                by_stadium[sid].append({"id": r[ix["game_id"]], "season": season,
                    "date": r[ix["date"]], "home_id": r[ix["home_id"]], "away_id": r[ix["away_id"]],
                    "home_score": r[ix["home_score"]], "away_score": r[ix["away_score"]],
                    "completed": bool(r[ix["completed"]]), "neutral": bool(r[ix["neutral"]])})
    stadiums = []
    for sid, name, city, state, lat, lon, capacity in conn.execute(
            "SELECT stadium_id,stadium_name,city,state,latitude,longitude,capacity FROM stadiums ORDER BY stadium_name,stadium_id"):
        games = by_stadium[sid]
        if not hosts[sid] and not games:
            continue
        completed = sorted((g for g in games if g["completed"]), key=lambda g: (g["date"], g["id"]), reverse=True)
        upcoming = sorted((g for g in games if not g["completed"]), key=lambda g: (g["date"], g["id"]))
        stadiums.append({"id": sid, "name": name, "city": city, "state": state,
                         "lat": lat, "lon": lon, "capacity": capacity, "teams": hosts[sid],
                         "completed_count": len(completed), "upcoming": upcoming[:5], "recent": completed[:5]})
    return {"stadiums": stadiums}


# A game page needs ONE game's box score. Exported whole, a season was 17 MB --
# 1.6 MB gzipped -- downloaded to show one game, and it grew with every season
# played. Sharded on the game id, a game page fetches about a thirtieth of that
# and the stored bytes are unchanged. The Stats view, which genuinely aggregates
# a whole season, asks for every shard instead.
BOX_SCORE_SHARDS = 32


def box_score_shard(game_id) -> int:
    """Which shard holds a game, by a FLOORED modulo.

    Floored, because JavaScript's % keeps the sign of the dividend and Python's
    does not: for a negative id the two disagree and the page would ask for a
    file the exporter never wrote. The same trap the player pages hit.
    """
    return int(game_id) % BOX_SCORE_SHARDS


# Published GitHub Pages sites are capped at 1 GB and ui/ had reached 637 MB,
# 245 MB of it these box scores. The bytes are nearly all repetition: a line is
# `{"name":...,"stat":...,"id":...}`, so 19 bytes of key spelling per line, and
# within one shard a name and an athlete id recur once per statistic the player
# recorded -- 307,000 lines drawing on 8,056 names in 2025 alone. So a shard
# now carries its own string tables and positional rows, and the page puts the
# objects back. Measured whole-season: 66% off 2025, 70% off 2005. No value is
# dropped; this is spelling, not content.
#
# Version 1 is the object form, which a cached manifest may still name. The
# shapes are told apart by the file itself rather than by a flag: a v2 shard
# PUSHES its payload onto a queue the page drains, where v1 merged straight
# into window.__CFB_PLAYERS__. A page therefore reads whichever it is served.
BOX_SCORE_FORMAT = 2


class _StringTable:
    """Interns strings for one shard, in first-seen order.

    Per SHARD, never per season: a game page fetches one shard, so a table
    spanning the season would be bytes the reader must fetch and cannot use.
    """

    def __init__(self) -> None:
        self.items: list = []
        self._index: dict = {}

    def __call__(self, value) -> int:
        key = "" if value is None else str(value)
        if key not in self._index:
            self._index[key] = len(self.items)
            self.items.append(key)
        return self._index[key]


def encode_box_score_shard(season: int, games: dict) -> dict:
    """One shard's box scores as string tables plus positional rows.

    The inverse is decode_box_score_shard below and `decodeBoxScores` in
    ui/dashboard_shell.html, and tests hold all three to each other.
    """
    names, ids, categories, types = (_StringTable() for _ in range(4))
    out = {}
    for game_id, sides in games.items():
        out[str(game_id)] = [
            [side["name"], side["home_away"],
             [[categories(category["name"]), types(category["type"]),
               [[names(line["name"]), line["stat"], ids(line["id"])]
                for line in category["lines"]]]
              for category in side["categories"]]]
            for side in sides]
    return {"v": BOX_SCORE_FORMAT, "s": int(season), "n": names.items,
            "i": ids.items, "c": categories.items, "t": types.items, "g": out}


def decode_box_score_shard(payload: dict) -> dict:
    """The objects a page renders, back from the encoded shard.

    Here so a test can hold the encoder to a round trip in the language that
    wrote it; the page has its own copy of this because the page is what
    actually reads the file.

    An index the tables do not reach reads as an empty string, the same promise
    `decodeBoxScores` makes: a shard written by a different exporter than the
    reader was built from should cost that one value, not a whole box score.
    """
    def at(table, index):
        return table[index] if isinstance(index, int) and 0 <= index < len(table) else ""

    names, ids = payload["n"], payload["i"]
    categories, types = payload["c"], payload["t"]
    return {game_id: [{"name": side[0], "home_away": side[1],
                       "categories": [{"name": at(categories, category[0]),
                                       "type": at(types, category[1]),
                                       "lines": [{"name": at(names, line[0]), "stat": line[1],
                                                  "id": at(ids, line[2])}
                                                 for line in category[2]]}
                                      for category in side[2]]}
                      for side in sides]
            for game_id, sides in payload["g"].items()}


def write_box_score_shards(players_dir: Path, season: int, selected: dict) -> dict:
    """Write one season's box scores as shards, and return its manifest entry.

    A shard PUSHES onto a queue rather than assigning a season, so loading two
    of them keeps both and neither has to know what the other found. An empty
    shard is not written at all, and the entry names only the files that exist,
    because the page reads the entry to decide what to request.

    Every line is written, zeros included. CFBD publishes a row per rostered
    player per statistic, so 38.9% of lines read zero and the game page used to
    draw every one -- but the Stats hub reads these same shards and
    `aggregatePlayers` counts a player's GAMES from the lines that exist, so
    dropping them here moved 312 of 2025's player-category game counts and
    inflated every per-game average with them. The game page filters them when
    it renders instead; see `zeroBoxScoreStat` in ui/dashboard_shell.html.
    """
    shards: dict = {}
    for game_id, value in selected.items():
        shards.setdefault(box_score_shard(game_id), {})[game_id] = value
    files = {}
    for shard in sorted(shards):
        version = _write_js_expr(
            players_dir / str(season) / f"{shard}.js",
            "(window.__CFB_BOX_QUEUE__=window.__CFB_BOX_QUEUE__||[])"
            ".push({payload});",
            encode_box_score_shard(season, shards[shard]))
        files[str(shard)] = f"data/players/{season}/{shard}.js?v={version}"
    return {"shards": BOX_SCORE_SHARDS, "format": BOX_SCORE_FORMAT, "files": files}


# A game page's drive list and scoring summary. One row per drive, in the order
# they were played, sharded on the game id exactly as the box scores are -- so a
# game page asks for one drive shard and one box-score shard, and nothing else.
#
# The scores are the HOME team's, already resolved by src/load_drives.py, so no
# reader has to track which side had the ball. Everything here is stored, never
# recomputed in the browser.
# The score at BOTH ends of each drive, because CFBD's record of a game does
# not always begin at 0-0: game 332430152 (2013) opens its first drive at 7-0.
# A page that tracked a running total from zero would credit those 7 points to
# the first recorded drive. Each drive carries its own delta instead.
DRIVE_FIELDS = ["number", "home_offense", "result", "plays", "yards",
                "start_period", "start_clock", "end_period", "end_clock",
                "home_score_before", "away_score_before", "home_score", "away_score"]


def build_game_drives(conn: sqlite3.Connection) -> dict:
    """{season: {game_id: [drive rows]}}, oldest drive first.

    Empty when the drive archive has not been loaded -- a checkout with no
    `data/raw/drives` runs the whole export unchanged, leaving an empty drives
    map in the manifest and a game page that simply does not show the section.
    """
    if not conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='game_drives'").fetchone():
        return {}
    out: dict = defaultdict(lambda: defaultdict(list))
    for (season, game_id, number, home_offense, result, plays, yards,
         start_period, start_clock, end_period, end_clock,
         home_before, away_before, home_score, away_score) in conn.execute(
            "SELECT season_year, game_id, drive_number, is_home_offense, drive_result, plays, yards, "
            "       start_period, start_clock, end_period, end_clock, "
            "       home_score_before, away_score_before, home_score_after, away_score_after "
            "  FROM game_drives ORDER BY season_year, game_id, drive_number"):
        out[int(season)][str(game_id)].append(
            [number, home_offense, result, plays, yards,
             start_period, start_clock, end_period, end_clock,
             home_before, away_before, home_score, away_score])
    return {season: dict(games) for season, games in out.items()}


def write_drive_shards(drives_dir: Path, season: int, games: dict) -> dict:
    """One season's drives as shards, on the same rule the box scores use.

    Sharing the rule is the point: a game's drives and its box score land in the
    same shard index, so the two requests a game page makes are predictable and
    a change to one rule cannot leave the other asking for a file nobody wrote.
    """
    shards: dict = {}
    for game_id, rows in games.items():
        shards.setdefault(box_score_shard(game_id), {})[game_id] = rows
    files = {}
    for shard in sorted(shards):
        version = _write_js_expr(
            drives_dir / str(season) / f"{shard}.js",
            "(window.__CFB_DRIVES__=window.__CFB_DRIVES__||{{}}),"
            "Object.assign(window.__CFB_DRIVES__[%d]=window.__CFB_DRIVES__[%d]||{{}},"
            "{payload});" % (season, season), shards[shard])
        files[str(shard)] = f"data/drives/{season}/{shard}.js?v={version}"
    return {"shards": BOX_SCORE_SHARDS, "files": files}


# Each side's RUSHING and PASSING efficiency for one game, from
# game_team_advanced's play-type splits. The four headline numbers of that
# table (plays, Success Rate, PPA, explosiveness) already reach the game page
# through build_game_details; these twelve columns reached nothing but
# src/build_adjusted_stats.py, so the one thing a reader could not see was
# WHERE a performance came from -- an offence that succeeded on the ground and
# one that succeeded through the air carry the same Success Rate.
#
# OFFENCE ONLY, on the rule DETAIL_FIELDS already states and which was
# re-measured over all 45,468 team-game rows in data/raw/game_advanced_*.csv:
# a team's def_* split is its opponent's off_* split to six decimals in every
# row, and every row is paired. Exporting both would be the same numbers twice.
#
# Positional rows rather than named keys: the names are six long strings that
# would otherwise be repeated for both sides of every game, and the archive is
# re-fetchable for 2001-2026.
GAME_SPLIT_FIELDS = ["rush_success_rate", "rush_ppa", "rush_explosiveness",
                     "pass_success_rate", "pass_ppa", "pass_explosiveness"]
GAME_SPLIT_COLUMNS = ["off_" + f for f in GAME_SPLIT_FIELDS]


def build_game_splits(conn: sqlite3.Connection) -> dict:
    """{season: {game_id: {"away": [six values], "home": [...]}}}.

    Empty when the table or its split columns are absent, so a checkout
    without them exports unchanged and the page draws no section.

    A side whose six values are all NULL is left out rather than written as a
    row of nulls: CFBD reported the game but not the splits, and the two are
    different facts. A side that cannot be told apart from the `games` row is
    left out for the reason build_team_box gives -- one team's numbers under
    the other team's name is the failure a reader could not detect.
    """
    if not conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' "
                        "AND name='game_team_advanced'").fetchone():
        return {}
    have = {r[1] for r in conn.execute("PRAGMA table_info(game_team_advanced)")}
    if not set(GAME_SPLIT_COLUMNS) <= have:
        return {}
    sides = {(gid, home): "home" for gid, home in conn.execute(
        "SELECT game_id, home_team_id FROM games WHERE home_team_id IS NOT NULL")}
    sides.update({(gid, away): "away" for gid, away in conn.execute(
        "SELECT game_id, away_team_id FROM games WHERE away_team_id IS NOT NULL")})
    out: dict = defaultdict(dict)
    for row in conn.execute(
            "SELECT season_year, game_id, team_id, " + ", ".join(GAME_SPLIT_COLUMNS) +
            "  FROM game_team_advanced ORDER BY season_year, game_id"):
        season, game_id, team_id = row[0], row[1], row[2]
        side = sides.get((game_id, team_id))
        if side is None:
            continue
        values = [_r(v, 3) for v in row[3:]]
        if all(v is None for v in values):
            continue
        out[int(season)].setdefault(str(game_id), {})[side] = values
    return {season: dict(games) for season, games in out.items()}


def write_game_split_shards(splits_dir: Path, season: int, games: dict) -> dict:
    """One season's play-type splits as shards, on the box scores' own rule."""
    shards: dict = {}
    for game_id, value in games.items():
        shards.setdefault(box_score_shard(game_id), {})[game_id] = value
    files = {}
    for shard in sorted(shards):
        version = _write_js_expr(
            splits_dir / str(season) / f"{shard}.js",
            "(window.__CFB_GAME_SPLITS__=window.__CFB_GAME_SPLITS__||{{}}),"
            "Object.assign(window.__CFB_GAME_SPLITS__[%d]=window.__CFB_GAME_SPLITS__[%d]||{{}},"
            "{payload});" % (season, season), shards[shard])
        files[str(shard)] = f"data/game_splits/{season}/{shard}.js?v={version}"
    return {"shards": BOX_SCORE_SHARDS, "files": files}


# The conventional team box score -- first downs, third downs, total yards,
# turnovers, penalties, time of possession -- sharded on the same rule, so a
# game page's third request lands beside the other two. Small next to the
# player lines: about 30 values a team rather than 300, which is why this is
# a plain payload with no string table.
def build_team_box(conn: sqlite3.Connection) -> dict:
    """{season: {game_id: {"away": {category: value}, "home": {...}}}}.

    Empty when the archive has not been loaded, so a checkout with no
    data/raw/game_team_stats_*.csv runs the export unchanged and the page
    simply does not draw the section.

    A team-game whose side cannot be told apart from the `games` row is left
    out rather than guessed: showing one team's totals under the other team's
    name is the one failure here that a reader could not detect.
    """
    if not conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' "
                        "AND name='game_team_stats'").fetchone():
        return {}
    sides = {(gid, home): "home" for gid, home in conn.execute(
        "SELECT game_id, home_team_id FROM games WHERE home_team_id IS NOT NULL")}
    sides.update({(gid, away): "away" for gid, away in conn.execute(
        "SELECT game_id, away_team_id FROM games WHERE away_team_id IS NOT NULL")})
    out: dict = defaultdict(lambda: defaultdict(dict))
    for season, game_id, team_id, category, stat in conn.execute(
            "SELECT season_year, game_id, team_id, category, stat FROM game_team_stats "
            "ORDER BY season_year, game_id"):
        side = sides.get((game_id, team_id))
        if side is None:
            continue
        out[int(season)][str(game_id)].setdefault(side, {})[category] = stat
    return {season: {gid: dict(v) for gid, v in games.items()}
            for season, games in out.items()}


def write_team_box_shards(box_dir: Path, season: int, games: dict) -> dict:
    """One season's team totals as shards, on the box scores' own rule."""
    shards: dict = {}
    for game_id, value in games.items():
        shards.setdefault(box_score_shard(game_id), {})[game_id] = value
    files = {}
    for shard in sorted(shards):
        version = _write_js_expr(
            box_dir / str(season) / f"{shard}.js",
            "(window.__CFB_TEAM_BOX__=window.__CFB_TEAM_BOX__||{{}}),"
            "Object.assign(window.__CFB_TEAM_BOX__[%d]=window.__CFB_TEAM_BOX__[%d]||{{}},"
            "{payload});" % (season, season), shards[shard])
        files[str(shard)] = f"data/team_box/{season}/{shard}.js?v={version}"
    return {"shards": BOX_SCORE_SHARDS, "files": files}


# A player page wants ONE player's career, game by game. The archive holds
# 1,045,854 player-game-category rows across 85,583 people -- about 83 MB of
# them for games this project also holds -- so the log is written per SEASON
# and, inside a season, sharded on the PLAYER id. Both halves of that matter:
#
#   Sharded, because a page that wanted one career would otherwise download
#   every career. A shard is about 56 KB, and a four-season player fetches
#   four of them.
#
#   Per season, because this is published into main on every deploy. Sharded
#   on the player alone, one Saturday's games would touch the shard of every
#   player who played, which is all of them, and each deploy would add 83 MB
#   of new blobs to the repository's history. Per season, only the season
#   being played is rewritten and the other twenty-two stay byte-identical.
#
# Floored modulo, because 29,162 athlete ids in this archive are negative and
# JavaScript's % keeps the sign of the dividend where Python's does not.
GAME_LOG_SHARDS = 64
# Each row: the game, so the page can link to it; enough of the game to read
# the line without a second fetch; then the line itself. Append-only, like
# FIELDS -- an older position never moves.
GAME_LOG_FIELDS = ["game_id", "date", "opponent_id", "home", "points_for",
                   "points_against", "stats", "kickoff_utc", "neutral"]


def game_log_shard(player_id) -> int:
    return int(player_id) % GAME_LOG_SHARDS


def build_player_game_logs(payloads: dict, archives: dict, team_ids: dict) -> dict:
    """season -> player_id -> [[game_id, date, opponent, home, pf, pa, stats, kickoff, neutral], ...].

    Newest game first, which is the order a career is read in. A game the
    database does not hold is skipped rather than exported without an opponent:
    the box-score archive covers games this project never rated. A team side
    the alias map cannot resolve is skipped for the same reason -- a line with
    no opponent is a line nobody can read.
    """
    games = {}
    for season, payload in payloads.items():
        for row in payload["games"]:
            if not row[4]:                       # completed only -- a line needs a game played
                continue
            games[str(row[0])] = (row[2], row[8], row[9], row[10], row[11], row[3], row[6])

    logs: dict = defaultdict(lambda: defaultdict(dict))
    for season in sorted(archives):
        for game_id, sides in archives[season].items():
            game = games.get(str(game_id))
            if game is None or not isinstance(sides, list):
                continue
            date, home_id, away_id, home_score, away_score, kickoff, neutral = game
            for side in sides:
                if not isinstance(side, dict):
                    continue
                team_id = team_ids.get(side.get("name"))
                if team_id is None or team_id not in (home_id, away_id):
                    continue
                at_home = team_id == home_id
                for category in side.get("categories", []):
                    for line in category.get("lines", []):
                        player_id = line.get("id")
                        if not player_id:
                            continue
                        row = logs[season][str(player_id)].setdefault(
                            str(game_id),
                            [int(game_id), date, away_id if at_home else home_id,
                             int(at_home),
                             home_score if at_home else away_score,
                             away_score if at_home else home_score, {},
                             kickoff, int(bool(neutral))])
                        row[6].setdefault(category["name"], {})[category["type"]] = line.get("stat")
    return {season: {player_id: sorted(rows.values(), key=lambda r: (r[1], r[0]), reverse=True)
                     for player_id, rows in players.items()}
            for season, players in logs.items()}


def build_game_log_index(logs: dict) -> dict:
    """player_id -> [season, ...], newest first.

    Which seasons a player has a line in is not derivable from his record: a
    roster snapshot covers 2009 onward and the season-statistic feed 2009-2025,
    while the box scores start in 2005, so a season with a line and no roster
    row is invisible to anything that guesses from the player's own page.
    Measured against this archive the gap is large -- 2,056 players with a 2008
    line, 1,497 with a 2025 one -- so the export says outright which seasons to
    ask for.
    """
    seasons: dict = defaultdict(list)
    for season in sorted(logs, reverse=True):
        for player_id in logs[season]:
            seasons[player_id].append(int(season))
    return seasons


def write_game_log_index(out_dir: Path, index: dict) -> dict:
    """Write the index on the same shard key as the logs and return its entry.

    Same key, so a page's index shard and its log shards are one family; the
    page fetches the index beside the player's own record rather than after
    it, which keeps a career page at two round trips.
    """
    index_dir = out_dir / "game_logs" / "index"
    index_dir.mkdir(parents=True, exist_ok=True)
    shards: dict = defaultdict(dict)
    for player_id, seasons in index.items():
        shards[game_log_shard(player_id)][player_id] = seasons
    files = {}
    for shard in range(GAME_LOG_SHARDS):
        version = _write_js_expr(
            index_dir / f"{shard}.js",
            "(window.__CFB_GAME_LOG_SEASONS__=window.__CFB_GAME_LOG_SEASONS__||{{}})"
            "[%d]=" % shard + "{payload};",
            shards.get(shard, {}))
        files[str(shard)] = f"data/game_logs/index/{shard}.js?v={version}"
    return files


def write_game_log_shards(out_dir: Path, logs: dict) -> dict:
    """Write the logs as per-season shards and return the manifest entry.

    Every shard of a season that exists is written, empty ones included,
    because the page asks for its own shard before it can know whether that
    shard holds anything and a 404 in the console is a bug report. A season
    with no archive is absent from the manifest entirely, which is how the
    page knows not to ask for it.
    """
    log_dir = out_dir / "game_logs"
    if log_dir.exists():
        shutil.rmtree(log_dir)                                       # no orphan shards
    log_dir.mkdir(parents=True)
    seasons = {}
    for season in sorted(logs):
        shards: dict = defaultdict(dict)
        for player_id, rows in logs[season].items():
            shards[game_log_shard(player_id)][player_id] = rows
        files = {}
        for shard in range(GAME_LOG_SHARDS):
            # Merged into the season rather than assigned to it, so a page
            # that needs two shards of one season keeps both.
            version = _write_js_expr(
                log_dir / str(season) / f"{shard}.js",
                "(window.__CFB_GAME_LOGS__=window.__CFB_GAME_LOGS__||{{}})"
                "[%d]=window.__CFB_GAME_LOGS__[%d]||{{}},"
                "window.__CFB_GAME_LOGS__[%d][%d]=" % (season, season, season, shard) +
                "{payload};",
                shards.get(shard, {}))
            files[str(shard)] = f"data/game_logs/{season}/{shard}.js?v={version}"
        seasons[str(season)] = files
    return {"shards": GAME_LOG_SHARDS, "fields": GAME_LOG_FIELDS, "seasons": seasons,
            "index": write_game_log_index(out_dir, build_game_log_index(logs))}


# ---- Returning production -------------------------------------------------
#
# Thirteen seasons sat in data/raw and in no table at all until
# src/load_returning_production.py; the only thing that ever read them was the
# calibration that REJECTED the feed as an Elo input. It is kept as its own
# measurement, so here it is as one, and nothing downstream of this treats it
# as a rating.
RETURNING_FIELDS = ["team_id", "percent_ppa", "percent_passing_ppa",
                    "percent_rushing_ppa", "percent_receiving_ppa",
                    "usage", "total_ppa"]


def build_returning_production(conn: sqlite3.Connection) -> dict:
    """{season: payload} of each team's returning share.

    The absolute `total_ppa` comes last and is kept because a share on its own
    cannot tell a team that returns 80% of very little from one that returns
    80% of a great deal.
    """
    if not conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' "
                        "AND name='team_returning_production'").fetchone():
        return {}
    out = defaultdict(list)
    for row in conn.execute(
            "SELECT season_year, " + ", ".join(RETURNING_FIELDS) +
            " FROM team_returning_production ORDER BY season_year, team_id"):
        season, team_id = int(row[0]), int(row[1])
        out[season].append([team_id] + [
            None if value is None else round(float(value), 4) for value in row[2:]])
    return {season: {"season": season, "fields": RETURNING_FIELDS, "teams": teams}
            for season, teams in out.items()}


def write_returning_production(out_dir: Path, payloads: dict) -> dict:
    """One file per season that has the measurement, and none for the rest."""
    directory = out_dir / "returning"
    if directory.exists():
        shutil.rmtree(directory)                                 # no orphan seasons
    if not payloads:
        return {}
    directory.mkdir(parents=True)
    files = {}
    for season, payload in sorted(payloads.items()):
        version = _write_js(
            directory / f"{season}.js",
            f"(window.__CFB_RETURNING__=window.__CFB_RETURNING__||{{}})[{season}]", payload)
        files[str(season)] = f"data/returning/{season}.js?v={version}"
    return files


# ---- The betting market, one number per game -------------------------------
#
# game_lines has held 40,490 rows since 2013 -- eleven providers over fourteen
# seasons -- and src/measure_vs_market.py was its only reader, for the one
# aggregate behind the track-record page. No game page had ever shown a line.
#
# The provider choice is NOT made again here. measure_vs_market.PROVIDER_PREFERENCE
# and best_line() already decide which book speaks for a game, and they were
# reviewed when the track record was built; reimplementing the choice would let
# a game page quote one number while the page measuring the model against it
# quoted another.
MARKET_FIELDS = ["game_id", "market_home_margin", "over_under", "provider", "closing"]


def build_market_lines(conn: sqlite3.Connection) -> dict:
    """{season: payload} of one line per priced game.

    `market_home_margin` is the market's expected HOME margin, in the direction
    every margin in this database runs (+7 is "home by 7"), not CFBD's own
    opposite-signed `spread`.

    `closing` says whether this is a CLOSING line. CFBD serves the current
    number for a game yet to kick off and the closing one once it has finished,
    in the same column, so a file fetched mid-season holds both and nothing in
    the row says which. The snapshot's own record of the result separates them:
    a capture taken before the game ended cannot carry its score. A page must
    not call a number captured in October a game's closing line.
    """
    if not conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' "
                        "AND name='game_lines'").fetchone():
        return {}
    sys.path.insert(0, str(REPO / "src"))
    from measure_vs_market import best_line

    rows = defaultdict(list)
    for gid, season, provider, margin, total, home, away in conn.execute(
            "SELECT game_id, season_year, provider, market_home_margin, over_under, "
            "snapshot_home_score, snapshot_away_score FROM game_lines "
            "WHERE market_home_margin IS NOT NULL"):
        rows[(int(season), int(gid))].append(
            (provider, float(margin), total, home is not None and away is not None))

    out = defaultdict(list)
    for (season, gid), lines in sorted(rows.items()):
        chosen = best_line([(provider, margin) for provider, margin, _, _ in lines])
        if not chosen:
            continue
        provider, margin = chosen
        # The total and the closing flag belong to the SAME capture as the
        # spread, never to whichever other book happened to report one.
        total, closing = next((t, c) for p, _, t, c in lines if p == provider)
        out[season].append([gid, round(margin, 1),
                            None if total is None else round(float(total), 1),
                            provider, 1 if closing else 0])
    return {season: {"season": season, "fields": MARKET_FIELDS, "games": games}
            for season, games in out.items()}


def write_market_lines(out_dir: Path, payloads: dict) -> dict:
    """One file per season that HAS lines, so the other 33 cost no request."""
    lines_dir = out_dir / "lines"
    if lines_dir.exists():
        shutil.rmtree(lines_dir)                                 # no orphan seasons
    if not payloads:
        return {}
    lines_dir.mkdir(parents=True)
    files = {}
    for season, payload in sorted(payloads.items()):
        version = _write_js(
            lines_dir / f"{season}.js",
            f"(window.__CFB_LINES__=window.__CFB_LINES__||{{}})[{season}]", payload)
        files[str(season)] = f"data/lines/{season}.js?v={version}"
    return files


def _write_js(path: Path, global_expr: str, payload) -> str:
    body = json.dumps(payload, separators=(",", ":"))
    path.write_text(f"{global_expr}={body};\n", encoding="utf-8")
    return hashlib.sha256(path.read_bytes()).hexdigest()[:10]


def _write_js_expr(path: Path, template: str, payload) -> str:
    """Like _write_js, but the payload goes where {payload} sits in `template`.

    A shard has to MERGE into its season rather than assign it, so the payload
    is an argument in the middle of an expression instead of a right-hand side.
    """
    body = json.dumps(payload, separators=(",", ":"))
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(template.format(payload=body) + "\n", encoding="utf-8")
    return hashlib.sha256(path.read_bytes()).hexdigest()[:10]


def export(conn: sqlite3.Connection, out_dir: Path = OUT_DIR) -> dict:
    payloads = build_season_payloads(conn, build_upcoming(conn, elo_config()))
    games_dir = out_dir / "games"
    if games_dir.exists():
        shutil.rmtree(games_dir)                                     # no orphan seasons
    games_dir.mkdir(parents=True)
    seasons = []
    for season in sorted(payloads):
        p = payloads[season]
        v = _write_js(games_dir / f"{season}.js", f"(window.__CFB_GAMES__=window.__CFB_GAMES__||{{}})[{season}]", p)
        seasons.append({"season": season, "completed": sum(r[4] for r in p["games"]),
                        "scheduled": sum(1 - r[4] for r in p["games"]), "src": f"data/games/{season}.js?v={v}"})
    sv = _write_js(out_dir / "search_index.js", "window.__CFB_SEARCH__", build_search_index(conn, payloads))
    stadium_version = _write_js(out_dir / "stadiums.js", "window.__CFB_STADIUMS__", build_stadium_payload(conn, payloads))
    details, series = {}, []
    for sub in ("details", "series"):
        if (out_dir / sub).exists():
            shutil.rmtree(out_dir / sub)
        (out_dir / sub).mkdir(parents=True)
    for season, p in sorted(build_game_details(conn).items()):
        v = _write_js(out_dir / "details" / f"{season}.js", f"(window.__CFB_DETAILS__=window.__CFB_DETAILS__||{{}})[{season}]", p)
        details[str(season)] = f"data/details/{season}.js?v={v}"
    # Player lines have independent coverage. Only export known game IDs and
    # never imply that the absence of a box score means a player recorded zero.
    players_dir = out_dir / "players"
    if players_dir.exists():
        shutil.rmtree(players_dir)                                   # no orphan shards
    players_dir.mkdir(parents=True)
    players = {}
    raw_players = REPO / "data" / "raw" / "player_boxscores"
    aliases = team_alias_map(conn)
    archives = {}
    for season, payload in sorted(payloads.items()):
        archive = canonical_box_score_teams(
            player_archive.read_season(raw_players, season), aliases)
        if not archive:
            continue
        known = {str(row[0]) for row in payload["games"] if row[4]}
        selected = {gid: value for gid, value in archive.items() if gid in known and value}
        if not selected:
            continue
        archives[season] = selected
        players[str(season)] = write_box_score_shards(players_dir, season, selected)
    returning = write_returning_production(out_dir, build_returning_production(conn))
    market_lines = write_market_lines(out_dir, build_market_lines(conn))
    # Drive-by-drive records, sharded the same way and for the same reason.
    drives_dir = out_dir / "drives"
    if drives_dir.exists():
        shutil.rmtree(drives_dir)                                    # no orphan shards
    drives = {}
    all_drives = build_game_drives(conn)
    if all_drives:
        drives_dir.mkdir(parents=True)
        for season, games in sorted(all_drives.items()):
            known = {str(row[0]) for row in payloads.get(season, {}).get("games", []) if row[4]}
            selected = {gid: rows for gid, rows in games.items() if gid in known and rows}
            if selected:
                drives[str(season)] = write_drive_shards(drives_dir, season, selected)
    # The conventional team totals, sharded beside the drives.
    team_box_dir = out_dir / "team_box"
    if team_box_dir.exists():
        shutil.rmtree(team_box_dir)                                  # no orphan shards
    team_box = {}
    all_team_box = build_team_box(conn)
    if all_team_box:
        team_box_dir.mkdir(parents=True)
        for season, games in sorted(all_team_box.items()):
            known = {str(row[0]) for row in payloads.get(season, {}).get("games", []) if row[4]}
            selected = {gid: value for gid, value in games.items() if gid in known and value}
            if selected:
                team_box[str(season)] = write_team_box_shards(team_box_dir, season, selected)
    # The rushing/passing splits of the same games, sharded the same way, so a
    # game page's fourth request lands in the same shard index as the other
    # three.
    splits_dir = out_dir / "game_splits"
    if splits_dir.exists():
        shutil.rmtree(splits_dir)                                    # no orphan shards
    game_splits = {}
    all_game_splits = build_game_splits(conn)
    if all_game_splits:
        splits_dir.mkdir(parents=True)
        for season, games in sorted(all_game_splits.items()):
            known = {str(row[0]) for row in payloads.get(season, {}).get("games", []) if row[4]}
            selected = {gid: value for gid, value in games.items() if gid in known and value}
            if selected:
                game_splits[str(season)] = write_game_split_shards(splits_dir, season, selected)
    # The same lines, turned the other way up: by player rather than by game, so
    # a player page can show a career game by game without fetching a season of
    # box scores per season played.
    team_ids = {name: tid for tid, name in conn.execute("SELECT team_id, team_name FROM teams")}
    game_logs = write_game_log_shards(out_dir, build_player_game_logs(payloads, archives, team_ids))
    # P1-05/06: one file per season, loaded only when the week-by-week view opens.
    timeline_dir = out_dir / "elo_timeline"
    if timeline_dir.exists():
        shutil.rmtree(timeline_dir)                                  # no orphan seasons
    timeline_dir.mkdir(parents=True)
    elo_timeline = {}
    for season, p in sorted(build_timeline(conn).items()):
        v = _write_js(timeline_dir / f"{season}.js",
                      f"(window.__CFB_ELO_TIMELINE__=window.__CFB_ELO_TIMELINE__||{{}})[{season}]", p)
        elo_timeline[str(season)] = f"data/elo_timeline/{season}.js?v={v}"

    # The ballots of a season the ratings do not reach. AP runs from 1936 and
    # `games` from 1980, so 44 seasons of polls had no file to ride in and no
    # season in the menu to be asked for. A season is offered to the reader
    # exactly when its payload is written here -- one source of truth, so a
    # menu can never name a season with nothing behind it.
    poll_dir = out_dir / "polls"
    if poll_dir.exists():
        shutil.rmtree(poll_dir)                                      # no orphan seasons
    poll_archive_files = {}
    rated = {int(season) for season in elo_timeline}
    for season in poll_only_seasons(conn, rated):
        payload = poll_archive(conn, season)
        if not payload:
            continue
        poll_dir.mkdir(parents=True, exist_ok=True)
        v = _write_js(poll_dir / f"{season}.js",
                      f"(window.__CFB_POLL_ARCHIVE__=window.__CFB_POLL_ARCHIVE__||{{}})[{season}]",
                      payload)
        poll_archive_files[str(season)] = f"data/polls/{season}.js?v={v}"

    # Schedule strength, one file per season like the Elo timeline above: the
    # whole history is 1.5 MB and the manifest is fetched on every page view,
    # so only the list of seasons goes in it.
    schedule_dir = out_dir / "schedule_strength"
    if schedule_dir.exists():
        shutil.rmtree(schedule_dir)                                  # no orphan seasons
    schedule_dir.mkdir(parents=True)
    schedule_strength = {}
    for season in sorted(payloads):
        table = build_schedule_season(conn, int(season))
        if not table["teams"]:
            continue
        v = _write_js(schedule_dir / f"{season}.js",
                      f"(window.__CFB_SCHEDULE_STRENGTH__=window.__CFB_SCHEDULE_STRENGTH__||{{}})[{season}]",
                      table)
        schedule_strength[str(season)] = f"data/schedule_strength/{season}.js?v={v}"

    # Opponent-adjusted team statistics, one file per season for the same reason:
    # the view opens on one season and nothing else needs the other forty-six.
    adjusted_dir = out_dir / "adjusted_stats"
    if adjusted_dir.exists():
        shutil.rmtree(adjusted_dir)                                  # no orphan seasons
    adjusted_dir.mkdir(parents=True)
    adjusted_stats = {}
    for season in sorted(payloads):
        table = build_adjusted_season(conn, int(season))
        # A season with no metric fitted has nothing to show, and is absent from
        # the manifest rather than present and empty -- the view then says the
        # season has none instead of rendering an empty table.
        if not table["metrics"]:
            continue
        v = _write_js(adjusted_dir / f"{season}.js",
                      f"(window.__CFB_ADJUSTED_STATS__=window.__CFB_ADJUSTED_STATS__||{{}})[{season}]",
                      table)
        adjusted_stats[str(season)] = f"data/adjusted_stats/{season}.js?v={v}"

    # Browsable People boards: career statistical leaders and coach wins above
    # expectation. One 69 KB file -- these are summed from 1,112,976 season
    # statistics, which is not work a browser can do, and the landing page
    # needs all of them at once.
    boards_payload = build_people_boards(conn)
    people_boards = None
    if boards_payload:
        bv = _write_js(out_dir / "people_boards.js", "window.__CFB_PEOPLE_BOARDS__",
                       boards_payload)
        people_boards = f"data/people_boards.js?v={bv}"
        print(f"people boards: {len(boards_payload['leaders'])} career boards, "
              f"{len(boards_payload['coaches'].get('coaches', []))} coaches")
    # Recruiting. Two shapes, because they are read differently: every
    # attributable class in ONE file (93 KB, and the ranking board and a team's
    # whole class history both come out of it), and one file per season for
    # that season's signees, which only a reader opening a class ever needs.
    recruiting_classes = build_recruiting_classes(conn)
    recruiting = None
    if recruiting_classes:
        cv = _write_js(out_dir / "recruiting_classes.js", "window.__CFB_RECRUITING__",
                       recruiting_classes)
        signee_dir = out_dir / "recruiting"
        if signee_dir.exists():
            shutil.rmtree(signee_dir)                                # no orphan seasons
        signees = build_recruiting_signees(conn)
        # NOT `seasons`: that name already holds the list of per-season game
        # files this function built above, and the manifest's own top-level
        # "seasons" is that list. Reusing the name here replaced it with this
        # dict, and the only symptom was a TypeError in the closing print --
        # by which point a manifest naming no season files had been written.
        signee_seasons = {}
        if signees:
            signee_dir.mkdir(parents=True)
            for season, payload in sorted(signees.items()):
                v = _write_js(signee_dir / f"{season}.js",
                              f"(window.__CFB_SIGNEES__=window.__CFB_SIGNEES__||{{}})[{season}]",
                              payload)
                signee_seasons[str(season)] = f"data/recruiting/{season}.js?v={v}"
        recruiting = {"classes": f"data/recruiting_classes.js?v={cv}",
                      "seasons": signee_seasons}
        print(f"recruiting: {len(recruiting_classes['classes'])} classes and "
              f"{sum(len(p['teams']) for p in signees.values())} team-seasons of signees")

    # National award winners. One file, not one per season: a player page needs
    # the trophies one person won, which are spread across his career, and the
    # awards view needs every winner of one trophy, which is spread across every
    # season. Either page would have to fetch the whole archive anyway.
    awards_payload = build_awards_payload(conn)
    awards = None
    if awards_payload["winners"]:
        av = _write_js(out_dir / "awards.js", "window.__CFB_AWARDS__", awards_payload)
        awards = f"data/awards.js?v={av}"
        linked = sum(1 for w in awards_payload["winners"] if "player" in w)
        print(f"awards: {len(awards_payload['winners'])} winners of "
              f"{len(awards_payload['awards'])} trophies, {linked} with a page")

    shard_payloads = build_series(payloads)
    for k in range(SERIES_SHARDS):
        p = shard_payloads.get(k, {"shard": k, "fields": SERIES_FIELDS, "pairs": {}})
        v = _write_js(out_dir / "series" / f"{k}.js", f"(window.__CFB_SERIES__=window.__CFB_SERIES__||{{}})[{k}]", p)
        series.append(f"data/series/{k}.js?v={v}")
    # Player and coach page data (v0.1.1). Guarded because a database built
    # before the person tables existed has none of them, and a dashboard still
    # has to build from it -- the pages then simply have nothing to open.
    people = None
    if conn.execute("SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'players'").fetchone():
        people = export_people(conn, out_dir / "people")

    # Team-page data, sharded by team AND by season (see split_team_pages).
    # It is written HERE rather than by build_dashboard.py so the paths and
    # their content versions land in this manifest, the way the people files
    # already do -- a version the page reads is better than one substituted
    # into the shell, because the shell cannot have one per shard.
    team_pages = write_team_pages(
        build_team_pages(conn, load_national_champions(conn)),
        out_dir / "team_pages")

    manifest = {"seasons": seasons, "search_index": f"data/search_index.js?v={sv}",
                "stadiums": f"data/stadiums.js?v={stadium_version}", "game_fields": FIELDS,
                "details": details, "players": players, "game_logs": game_logs, "series": series, "series_shards": SERIES_SHARDS,
                "drives": drives, "drive_fields": DRIVE_FIELDS,
                # Which seasons have the conventional team box score, so a game
                # page knows whether to ask for a shard before fetching one.
                "team_box": team_box,
                # Which seasons have the per-game rushing/passing splits, and
                # what the six positions of a row mean. Absent rather than
                # empty when no season has them, so the page can tell "the
                # archive does not carry this" from "this game had none".
                **({"game_splits": game_splits,
                    "game_split_fields": GAME_SPLIT_FIELDS} if game_splits else {}),
                # P1-05/06: which seasons have a week-by-week Elo table, so the view
                # knows whether it exists before fetching anything.
                "elo_timeline": elo_timeline,
                "poll_archive": poll_archive_files,
                "poll_first": {poll: season for poll, season
                               in sorted(poll_first_seasons(conn).items())},
                # Which seasons have a schedule-strength table (played and
                # remaining), so the view knows before fetching anything.
                "schedule_strength": schedule_strength,
                # Which seasons have an opponent-adjusted statistics table, so
                # the view knows before fetching anything.
                "adjusted_stats": adjusted_stats,
                # National award winners, absent rather than empty when the
                # database has none, so the pages can say there are none
                # instead of fetching a file that is not there.
                **({"awards": awards} if awards else {}),
                # Absent rather than empty when the season-statistics archive
                # was never loaded, so People can stay a search box instead of
                # offering boards with nothing on them.
                **({"people_boards": people_boards} if people_boards else {}),
                # Absent rather than empty when the archive was never loaded,
                # so the tab and the board can be missing instead of drawing
                # a team that signed nobody.
                **({"recruiting": recruiting} if recruiting else {}),
                "model_params": model_params(),
                # P1-08: what each season actually has, so an absent metric can say
                # why it is absent instead of rendering as a zero.
                # Returning production, 2014-2026. Absent rather than empty
                # when the archive has not been loaded, so the view can be
                # missing instead of drawing an empty board.
                **({"returning": returning} if returning else {}),
                # One closing line per priced game, 2013-2026, in its own file
                # per season: only fourteen seasons have any, so the other
                # thirty-three cost a reader no request at all.
                **({"lines": market_lines} if market_lines else {}),
                # The box-score archive is files on disk, not a table, so its
                # coverage is counted here where the archives are already read
                # rather than by opening all 23 of them a second time.
                "coverage": build_coverage(
                    conn, box_scores={season: len(games) for season, games in archives.items()}),
                # The model's own track record, from the validation harness that
                # has been scoring it all along (see src/accuracy.py). Absent,
                # not empty, when no report has been generated, so the page can
                # be missing rather than blank.
                **({"accuracy": accuracy} if (accuracy := build_accuracy()) else {}),
                # The same track record against the closing line (see
                # src/measure_vs_market.py). Absent, not empty, when no line
                # archive has been loaded -- the market section of the page then
                # does not exist rather than rendering as a row of dashes.
                **({"market": market} if (market := build_market_report(conn)) else {}),
                # v0.1.1: player and coach pages. Absent, not empty, when the
                # database has no person tables, so the UI can tell "no data
                # here" from "no such feature".
                **({"people": people} if people else {}),
                # Where the team-page shards are. Absent rather than empty
                # when they have not been written, so the page can tell "not
                # built yet" from "this team has no data".
                **({"team_pages": team_pages} if team_pages else {})}
    (out_dir / "static_manifest.json").write_text(json.dumps(manifest, separators=(",", ":")), encoding="utf-8")
    return manifest


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--db", default=str(REPO / "db" / "league.db"))
    args = p.parse_args()
    conn = sqlite3.connect(args.db)
    m = export(conn)
    conn.close()
    games_bytes = sum((OUT_DIR / "games" / f"{s['season']}.js").stat().st_size for s in m["seasons"])
    print(f"Season game files: {len(m['seasons'])} seasons, {sum(s['completed'] for s in m['seasons'])} completed + "
          f"{sum(s['scheduled'] for s in m['seasons'])} scheduled games ({games_bytes:,} bytes total); "
          f"search index {(OUT_DIR / 'search_index.js').stat().st_size:,} bytes; "
          f"game details {len(m['details'])} seasons; drives {len(m['drives'])} seasons; "
          f"team box {len(m['team_box'])} seasons; "
          f"series {m['series_shards']} files; "
          f"schedule strength {len(m['schedule_strength'])} seasons; "
          f"adjusted stats {len(m['adjusted_stats'])} seasons; "

          f"Poll archive {len(m['poll_archive'])} unrated seasons · "
          f"Elo timeline {len(m['elo_timeline'])} seasons "
          f"({sum((OUT_DIR / 'elo_timeline' / f'{s}.js').stat().st_size for s in m['elo_timeline']):,} bytes)")


if __name__ == "__main__":
    main()
