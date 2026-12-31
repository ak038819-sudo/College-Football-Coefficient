#!/usr/bin/env python3
"""
Exports everything the dashboard needs into one JSON file:
  - team ratings by season (all years with data)
  - team 5yr rolling CoE (years with a computed window)
  - conference ratings by season (years with membership data, detected dynamically)
  - conference 5yr rolling CoE
  - CoE 2.0 conference five-season (entering) values, in the canonical
    bid-allocation order, plus the bonus magnitudes they were built with
  - current team-specific home-field estimates (analysis only, not live Elo)
  - the 12-team College Football Playoff field and its bracket for every
    season with the membership and standings data to build one (a year
    can have membership and still fail -- see the try/except around
    build_playoff_data). This is the real CFP format as of the 2025
    season; the invented 24-team model it replaced is still in the
    repository at src/coefficients/select_playoff_field_v2.py.

Usage:
    python src/export_dashboard_data.py --draw-seed 1 --out ui/dashboard_data.json
"""
from __future__ import annotations

import argparse
import csv
import json
import re
import sqlite3
import unicodedata
import sys
from collections import defaultdict
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent / "coefficients"))
# load_conference_coe_rank is still imported: the home page's conference board
# is ordered by it. It no longer allocates playoff bids -- the 12-team format
# has no per-conference bid table -- so it decides nothing about the field.
from select_playoff_field_v2 import load_conference_coe_rank  # noqa: E402
from select_cfp_field import (  # noqa: E402
    AUTO_BIDS, BYE_SEEDS, FIELD_SIZE, QUARTERFINALS, RANKING_LABEL, RANKING_NOTE,
    byes, conference_champions, first_round_games, load_team_elo,
    select_field,
)
from simulate_cfp_bracket import run_simulation  # noqa: E402
import real_cfp_bracket  # noqa: E402
from predict_upcoming import elo_config  # noqa: E402
import project_season  # noqa: E402
sys.path.insert(0, str(Path(__file__).parent))
from build_coe2_rollups import conference_coe2_rank, load_bonus_config  # noqa: E402
import random
from export_merits import build_team_merits

DATA_DIR = Path("data/processed")


def build_current_hfa(db_path: str) -> dict:
    """Export the current analysis estimates without implying production Elo uses them."""
    conn = sqlite3.connect(db_path)
    try:
        if not conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='team_hfa_current'").fetchone():
            return {"as_of": None, "season": None, "teams": []}
        columns = {r[1] for r in conn.execute("PRAGMA table_info(team_hfa_current)")}
        evidence = ", ".join(("h." + name) if name in columns else "NULL" for name in
                             ("weighted_actual_wins", "weighted_expected_wins", "prior_hfa"))
        rows = conn.execute(f"""
            SELECT t.team_name, h.season_year, h.as_of, h.adjusted_hfa,
                   h.elo_hfa_points, h.games_used, h.effective_n, h.lambda,
                   h.elo_points_at_bound, {evidence}
            FROM team_hfa_current h JOIN teams t ON t.team_id = h.team_id
            ORDER BY h.adjusted_hfa DESC, t.team_name
        """).fetchall()
        if not rows:
            return {"as_of": None, "season": None, "teams": []}
        as_of, season = rows[0][2], rows[0][1]
        if any(r[2] != as_of or r[1] != season for r in rows):
            raise ValueError("Current HFA export contains inconsistent dates or seasons")
        return {"as_of": as_of, "season": season, "teams": [
            {"team": name, "hfa": round(adjusted, 3),
             "elo_points": round(points, 1) if points is not None else None,
             "games": games, "effective_games": round(effective, 1),
             "evidence_weight": round(weight, 3), "points_at_bound": bool(at_bound),
             "weighted_actual_wins": round(actual, 2) if actual is not None else None,
             "weighted_expected_wins": round(expected, 2) if expected is not None else None,
             "prior_hfa": round(prior, 3) if prior is not None else None}
            for name, _, _, adjusted, points, games, effective, weight, at_bound, actual, expected, prior in rows
        ]}
    finally:
        conn.close()


def load_elo_by_season(db_path: str) -> dict:
    """
    Each team's END-OF-SEASON Elo rating: their postgame_elo from their
    LAST game (by date, game_id as tiebreak) within that season_year.
    elo_game_history is a per-GAME audit trail (build_elo.py, CoE 2.0
    Phase 2) with no season_year column of its own, so this joins
    through games for that and picks the season's final row per team
    via a window function. Elo itself is a single continuously-carried
    rating (unlike CoE's discrete per-season sums), so "end of season"
    is the natural snapshot for a season-by-season display -- there's
    no equivalent of CoE's 5yr rolling window for Elo, it's already a
    single running number.
    """
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    rows = conn.execute(
        """
        SELECT season_year, team_name, postgame_elo, elo_change FROM (
            SELECT g.season_year, t.team_name, e.postgame_elo, e.elo_change,
                   ROW_NUMBER() OVER (
                       PARTITION BY g.season_year, e.team_id
                       ORDER BY g.game_date DESC, e.game_id DESC
                   ) AS rn
            FROM elo_game_history e
            JOIN games g ON g.game_id = e.game_id
            JOIN teams t ON t.team_id = e.team_id
        )
        WHERE rn = 1
        """
    ).fetchall()
    conn.close()

    by_year = defaultdict(list)
    for r in rows:
        by_year[r["season_year"]].append({"team": r["team_name"], "elo": round(r["postgame_elo"], 1),
                                          "change": round(r["elo_change"], 1)})
    for year in by_year:
        by_year[year].sort(key=lambda x: -x["elo"])
    return dict(by_year)


def build_conference_elo_by_year(db_path: str, team_elo: dict) -> dict:
    """Mean member Elo by season, using that season's membership, never today's.

    A team without a completed game has no exported season Elo and is excluded
    from the mean; member/rated counts expose the coverage on the page.
    Independents are not a conference and cannot form a conference rating.
    """
    conn = sqlite3.connect(db_path)
    memberships = conn.execute(
        """SELECT m.season_year, m.conference_real, t.team_name
           FROM team_membership_by_season m
           JOIN teams t ON t.team_id = m.team_id
           WHERE m.conference_real IS NOT NULL
           ORDER BY m.season_year, m.conference_real, t.team_name"""
    ).fetchall()
    conn.close()
    ratings = {int(year): {r["team"]: r["elo"] for r in rows} for year, rows in team_elo.items()}
    groups = defaultdict(lambda: defaultdict(lambda: {"members": set(), "rated": {}}))
    for year, conference, team in memberships:
        if conference == "FBS Independents":
            continue
        group = groups[year][conference]
        group["members"].add(team)
        if team in ratings.get(year, {}):
            group["rated"][team] = ratings[year][team]
    return {
        str(year): sorted(({
            "conference": conference,
            "elo": round(sum(group["rated"].values()) / len(group["rated"]), 1),
            "rated": len(group["rated"]), "members": len(group["members"]),
        } for conference, group in leagues.items() if group["rated"]),
            key=lambda r: (-r["elo"], r["conference"]))
        for year, leagues in groups.items()
    }


def slugify(name: str) -> str:
    """
    URL slug for a team page (#team=<slug>). The dashboard's JS has a
    mirror of this function (slugify() in dashboard_shell.html) used only
    to resolve hand-typed URLs like #team=Indiana; tests/test_team_index.py
    and the Node check keep the two in agreement.
      "Miami (FL)" -> "miami-fl", "Texas A&M" -> "texas-am", "Hawai'i" -> "hawaii"
    """
    s = unicodedata.normalize("NFKD", name).encode("ascii", "ignore").decode("ascii")
    s = s.lower().replace("'", "").replace("&", "")
    return re.sub(r"[^a-z0-9]+", "-", s).strip("-")


def build_team_index(db_path: str) -> list[dict]:
    """
    One small row per team for the team-page router: stable team_id (the
    internal key everywhere new), canonical team_name, URL slug, and the
    team's most recent conference in team_membership_by_season. Raises if
    two teams would share a slug, since that would make a URL ambiguous.
    """
    conn = sqlite3.connect(db_path)
    teams = conn.execute("SELECT team_id, team_name FROM teams ORDER BY team_name").fetchall()
    latest_conf = {
        tid: (yr, conf)
        for tid, yr, conf in conn.execute(
            """
            SELECT m.team_id, m.season_year, m.conference_real
            FROM team_membership_by_season m
            JOIN (
                SELECT team_id, MAX(season_year) AS y
                FROM team_membership_by_season
                WHERE conference_real IS NOT NULL
                GROUP BY team_id
            ) last ON last.team_id = m.team_id AND last.y = m.season_year
            """
        )
    }
    conn.close()

    index, seen = [], {}
    for tid, name in teams:
        slug = slugify(name)
        if slug in seen:
            raise ValueError(f"Slug collision: {name!r} and {seen[slug]!r} both -> {slug!r}")
        seen[slug] = name
        yr_conf = latest_conf.get(tid)
        index.append({
            "id": tid,
            "name": name,
            "slug": slug,
            "conference": yr_conf[1] if yr_conf else None,
            "conference_year": yr_conf[0] if yr_conf else None,
        })
    return index


def load_team_records_by_year(db_path: str) -> dict:
    """
    {season: {team_id: [wins, losses, ties]}} from COMPLETED games only
    (both scores present). The games table only holds FBS-vs-FBS games
    (load_games.py skips non-FBS opponents), so these are records vs FBS
    opponents and the dashboard labels them that way.
    """
    conn = sqlite3.connect(db_path)
    rec: dict = defaultdict(lambda: defaultdict(lambda: [0, 0, 0]))
    for y, h, a, hs, as_ in conn.execute(
        """
        SELECT season_year, home_team_id, away_team_id, home_score, away_score
        FROM games
        WHERE home_score IS NOT NULL AND away_score IS NOT NULL
        """
    ):
        if hs > as_:
            rec[y][h][0] += 1
            rec[y][a][1] += 1
        elif hs < as_:
            rec[y][a][0] += 1
            rec[y][h][1] += 1
        else:
            rec[y][h][2] += 1
            rec[y][a][2] += 1
    conn.close()
    return {str(y): {str(t): v for t, v in d.items()} for y, d in rec.items()}


def load_non_fbs_records_by_year(db_path: str) -> dict:
    """
    {season: {team_id: [wins, losses, ties]}} against opponents this project
    holds no rating for -- overwhelmingly FCS teams.

    These games live in their own table so that no rating can read them (see
    sql/non_fbs_game_tables.sql), and nothing here changes that: this is export
    data for a record line, not model input.

    It exists because the team page contradicted itself. Its Analytics card and
    its Schedule tab have shown these games since the non-FBS loader landed,
    while the header beside the team's name read the rated record alone and
    called it "vs FBS opponents" -- so a team that had beaten an FCS opponent
    showed one record at the top of the page and a different one further down.
    The header is rendered synchronously from this payload, before the team's
    own export has loaded, so the count has to be here rather than there.

    Counted exactly as export_team_pages.py counts it, from the same rows.
    """
    conn = sqlite3.connect(db_path)
    try:
        if not conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='non_fbs_games'").fetchone():
            return {}
        rec: dict = defaultdict(lambda: defaultdict(lambda: [0, 0, 0]))
        for season, team_id, mine, theirs in conn.execute(
                """SELECT season_year, team_id, team_score, opponent_score FROM non_fbs_games
                   WHERE team_score IS NOT NULL AND opponent_score IS NOT NULL"""):
            rec[season][team_id][0 if mine > theirs else 1 if mine < theirs else 2] += 1
    finally:
        conn.close()
    return {str(y): {str(t): v for t, v in d.items()} for y, d in rec.items()}


def build_conference_board(db_path: str, membership_years: list[int]) -> dict:
    """
    {"season": S, "rows": [[conference, coeff_5yr], ...]} strongest first, for the
    latest season whose bid ranking can actually be computed (a season with no
    standings yet, e.g. before any games, falls back one year).
    """
    conn = sqlite3.connect(db_path)
    try:
        for season in sorted(membership_years, reverse=True)[:2]:
            ranked = load_conference_coe_rank(conn, season)
            if ranked:
                return {"season": season, "rows": [[c, round(v, 3)] for c, v in ranked]}
    finally:
        conn.close()
    return {"season": None, "rows": []}


def build_conference_coe2_5yr(db_path: str, version: str | None = None) -> dict:
    """
    {"<season>": [{conference, coe2_5yr, window, seasons_counted, external_games, rank}, ...]}
    strongest first: Conference CoE 2.0 over the seasons BEFORE that season -- the
    value ENTERING it, frozen (src/build_coe2_rollups.py, ENG-14). Early seasons
    carry a shorter window than five, which is why seasons_counted travels with
    every row.

    The ORDER and the exclusions are not decided here. They come from
    conference_coe2_rank(), which is the canonical bid-allocation contract
    ('FBS Independents' is not a league; a conference with no members that season
    cannot hold a rank in it). Everything else on the row is copied from
    conference_coe2_5yr_by_season so the window a number covers travels with it.

    ONE formula_version only -- the configured one. build_coe2_rollups.py keeps
    older versions' rows on purpose (that is what makes a v2 comparable against
    the v1 it supersedes), so an unfiltered read would list a conference once per
    version and pair its value with another version's window. A database whose
    rollups predate the configured version therefore exports nothing rather than
    a mixture: an absence the page reports honestly, where a mixture would be a
    wrong number nobody could spot.

    Empty until src/build_coe2_rollups.py has been run, which is why every caller
    must tolerate a missing season rather than render an absence as a zero.
    """
    conn = sqlite3.connect(db_path)
    try:
        if not conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND "
                            "name='conference_coe2_5yr_by_season'").fetchone():
            return {}
        rows = {(season, conf): rest for season, conf, *rest in conn.execute(
            """SELECT season_year, conference, window_start_year, window_end_year,
                      seasons_counted, external_games FROM conference_coe2_5yr_by_season
               WHERE formula_version = ?""", (version,))}
        out = {}
        for season in sorted({s for s, _ in rows}):
            ranked = conference_coe2_rank(conn, season, version)
            if not ranked:
                continue
            # Competition ranking (1, 2, 2, 4): two conferences on the same value
            # share a rank rather than being separated by float ordering.
            prev_value, prev_rank = None, 0
            season_rows = []
            for i, (conf, value) in enumerate(ranked, start=1):
                rank = prev_rank if value == prev_value else i
                prev_value, prev_rank = value, rank
                start, end, counted, external = rows[(season, conf)]
                season_rows.append({"conference": conf, "coe2_5yr": round(value, 3),
                                    "window": [start, end], "seasons_counted": counted,
                                    "external_games": external, "rank": rank})
            out[str(season)] = season_rows
        return out
    finally:
        conn.close()


def build_coe2_bonuses(config_path: Path = Path("config/model_config.json")) -> dict:
    """
    {"version", "values", "all_zero"} -- the bonus magnitudes a CoE 2.0 season
    total was built with.

    They all ship at 0.0 on purpose (see build_coe2_rollups.py), which means a
    season total is exactly the sum of its game awards. That is a fact a reader
    needs in order to read the number correctly, so it is exported rather than
    left as something the page has to assume.
    """
    if not config_path.exists():
        return {"version": None, "values": {}, "all_zero": True}
    cfg = json.loads(config_path.read_text(encoding="utf-8"))
    bonus = load_bonus_config(cfg.get("coe2_bonuses"))
    # Sorted: load_bonus_config builds its dict from a SET of category names, so
    # the insertion order changes between processes. Every other export in this
    # repo reproduces byte for byte on a rebuild, and the deploy job commits
    # "anything that actually changed" -- an unordered dict would hand it a
    # meaningless diff on every scheduled run.
    return {"version": bonus["version"], "values": dict(sorted(bonus["values"].items())),
            "all_zero": not any(bonus["values"].values())}


def build_polls(db_path: str, season) -> dict:
    """
    {"season": S, "ap": release|None, "cfp": release|None}, where release =
    {"season_type", "week", "rows": [[rank, team_id|None, school, first_place_votes|None, points|None]]}
    -- the latest release of each poll in `season` (postseason finals count as
    later than any regular-season week). A poll with no release this season is
    None, never an empty list, so the page can say "not released yet" honestly.
    """
    out = {"season": season, "ap": None, "cfp": None}
    if season is None:
        return out
    conn = sqlite3.connect(db_path)
    try:
        if not conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='poll_rankings'").fetchone():
            return out
        for poll in ("ap", "cfp"):
            latest = conn.execute(
                """SELECT season_type, week FROM poll_rankings WHERE season_year = ? AND poll = ?
                   ORDER BY (season_type = 'postseason') DESC, week DESC LIMIT 1""", (season, poll)).fetchone()
            if not latest:
                continue
            rows = conn.execute(
                """SELECT rank, team_id, school, first_place_votes, points FROM poll_rankings
                   WHERE season_year = ? AND poll = ? AND season_type = ? AND week = ?
                   ORDER BY rank, school""", (season, poll, latest[0], latest[1])).fetchall()
            out[poll] = {"season_type": latest[0], "week": latest[1], "rows": [list(r) for r in rows]}
    finally:
        conn.close()
    return out


def _build_upcoming(db_path: str) -> dict:
    from predict_upcoming import build_upcoming
    conn = sqlite3.connect(db_path)
    try:
        return build_upcoming(conn, elo_config())
    finally:
        conn.close()


def _build_bowls(db_path: str) -> dict:
    from bowl_marks import build_bowls
    conn = sqlite3.connect(db_path)
    try:
        return build_bowls(conn)
    finally:
        conn.close()


def years_with_membership_data(db_path: str) -> list[int]:
    """
    Which years actually have conference-membership data in the DB right
    now -- NOT a static range. This matters because the current season's
    membership can only come from a LIVE CFBD API fetch (a manual step
    with your own API key), which isn't captured in any committed file.
    A fresh --force rebuild (e.g. in CI, with no API key) will have games
    for the current year but zero membership rows for it, exactly like
    2010-2013 already correctly have no membership at all. Treating this
    dynamically means a year silently degrades to "ratings only, no
    playoff field" instead of crashing the whole export.
    """
    conn = sqlite3.connect(db_path)
    years = sorted(
        int(r[0])
        for r in conn.execute(
            "SELECT DISTINCT season_year FROM team_membership_by_season WHERE season_year >= 2014"
        )
    )
    conn.close()
    return years


def load_csv_by_year(filename: str, year_field: str) -> dict:
    out = defaultdict(list)
    with open(DATA_DIR / filename, newline="") as f:
        for r in csv.DictReader(f):
            out[int(r[year_field])].append(r)
    return out


def build_playoff_data(db_path: str, year: int, draw_seed: int, sims: int) -> dict:
    """Everything the three playoff pages render, for one season.

    `draw_seed` is accepted and ignored. The 12-team bracket is fully
    determined by the seeds -- there is no draw to seed -- but the flag is
    still on the CLI and in the deploy, so silently taking it is kinder than
    failing a build over an argument that no longer has a job.
    """
    cfg = elo_config()
    conn = sqlite3.connect(db_path)
    ranking = load_team_elo(conn, year)
    champions = conference_champions(conn, year)
    field = select_field(conn, year, ranking)
    conn.close()

    auto_teams = {q["team"] for q in field if q["bid_type"] == "auto"}
    champion_rows = sorted(
        ({"team": team, "conference": conf, "rating": round(ranking.get(team, 0.0), 1),
          "auto_bid": team in auto_teams}
         for conf, team in champions.items()),
        key=lambda r: (-r["rating"], r["team"]),
    )

    # The bracket the playoff actually played, beside the one this project
    # models. The Bracket view draws this when it exists; everything else on the
    # playoff pages is still the model's own field. Opened on its own connection
    # because the one above is closed by the time the field is seeded, and read
    # from the provider's classification alone -- see the module docstring.
    with sqlite3.connect(db_path) as real_conn:
        actual = real_cfp_bracket.build(real_conn, year, ranking_elo=ranking)

    counts, n_sims, sim_field, sim_ranking = run_simulation(db_path, year, sims, cfg=cfg)
    seed_of = {q["team"]: q["seed"] for q in sim_field}
    conf_of = {q["team"]: q["conference"] for q in sim_field}
    simulation = sorted(
        ({"team": team, "seed": seed_of[team], "conference": conf_of.get(team, ""),
          "rating": round(sim_ranking.get(team, 0.0), 1),
          "qf_pct": round(100 * c["qf"] / n_sims, 1),
          "sf_pct": round(100 * c["sf"] / n_sims, 1),
          "final_pct": round(100 * c["final"] / n_sims, 1),
          "champion_pct": round(100 * c["champion"] / n_sims, 1)}
         for team, c in counts.items()),
        key=lambda r: (-r["champion_pct"], r["seed"]),
    )

    return {
        # The real bracket, or None for a season the provider holds no playoff
        # games for (every season before 2014, and a season still being played
        # before its field is set).
        "actual": actual,
        # The format itself, so the page describes what it is actually
        # rendering rather than carrying its own copy of these numbers.
        "format": {"field_size": FIELD_SIZE, "auto_bids": AUTO_BIDS,
                   "bye_seeds": BYE_SEEDS, "seeding": "straight",
                   # What stands in for the committee, named by the module that
                   # does the ranking so the page cannot describe another metric.
                   "ranking": RANKING_LABEL, "ranking_note": RANKING_NOTE},
        "conference_champions": champion_rows,
        "field": [
            {"seed": q["seed"], "team": q["team"], "conference": q["conference"],
             "bid_type": q["bid_type"], "champion_of": q["champion_of"],
             "rating": round(q["rating"], 1)}
            for q in field
        ],
        "byes": [{"seed": q["seed"], "team": q["team"]} for q in byes(field)],
        "first_round": [
            {**g, "home_rating": round(g["home_rating"], 1),
             "away_rating": round(g["away_rating"], 1)}
            for g in first_round_games(field)
        ],
        # Which bye seed meets which first-round winner. Shipped rather than
        # hardcoded in the page, so the bracket graphic and the simulation
        # cannot disagree about the shape of the bracket.
        "quarterfinals": [{"bye_seed": s, "pair": list(pair)} for s, pair in QUARTERFINALS],
        "simulation": simulation,
        # The game model ships so the page's own Simulate button runs the same
        # probability as these odds, rather than keeping a second copy of it.
        # These are Elo's own terms: a logistic on the rating gap over `scale`,
        # with the host's rating raised by `home_field` and nothing added at a
        # neutral site.
        "sim_meta": {"n_sims": n_sims, "model": RANKING_LABEL.lower(),
                     "scale": cfg["scale"], "home_field": cfg["home_field"]},
    }


def build_projection(db_path: str, season: int, n_sims: int) -> dict | None:
    """Rest-of-season odds for a season still being played, or None.

    A finished season has nothing to project: every simulated run would be the
    same run, and the page would say twelve teams are in with certainty, which
    is what the Field page already says. So this returns None the moment the
    schedule is empty, and the UI drops the view rather than publishing a
    column of 100s and 0s.

    See src/coefficients/project_season.py for what one simulated season is
    and for the three limits of it.
    """
    if season is None:
        return None
    projection = project_season.project(db_path, season, n_sims)
    if not projection["unplayed"]:
        return None

    conn = sqlite3.connect(db_path)
    try:
        record = {
            name: {"conference": conf, "wins": w, "losses": lo, "ties": t}
            for name, conf, w, lo, t in conn.execute(
                """SELECT tm.team_name, r.conference, r.overall_wins, r.overall_losses, r.overall_ties
                   FROM conference_team_records_by_year r JOIN teams tm ON tm.team_id = r.team_id
                   WHERE r.season_year = ?""", (season,))
        }
        as_of = conn.execute(
            """SELECT MAX(game_date) FROM games WHERE season_year = ?
               AND home_score IS NOT NULL AND away_score IS NOT NULL""", (season,)).fetchone()[0]
        names = dict(conn.execute("SELECT team_id, team_name FROM teams"))
    finally:
        conn.close()

    # Games against opponents this project holds no rating for, counted into the
    # record line and the projected-win total but into nothing else.
    #
    # conference_team_records_by_year is built from the rated `games` table
    # alone, and so is every win project() banks, so this page would have shown
    # Arkansas at 1-10 while the header of its own team page -- changed in the
    # same commit -- showed the 2-10 it finished at. The odds in these columns
    # are untouched: they come from simulating rated games, which is the only
    # thing the ratings can simulate.
    #
    # Only completed games are counted, and every row in the table is one: a
    # future game against an unrated opponent is not in `scheduled_games`
    # either, so it is absent from the projection rather than counted as a loss.
    #
    # load_non_fbs_records_by_year keys its seasons and teams by STRING, because
    # what it exists for is a JSON payload the page reads. Both are converted
    # back here; reading it with an integer returns nothing, silently, and a
    # record that was never augmented looks exactly like a team with no such
    # game.
    unrated = {names[int(tid)]: wlt
               for tid, wlt in load_non_fbs_records_by_year(db_path).get(str(season), {}).items()
               if int(tid) in names}

    counts = projection["counts"]
    teams = []
    for row in project_season.rows_for_report(projection):
        banked = record.get(row["team"], {})
        extra = unrated.get(row["team"], [0, 0, 0])
        teams.append({**row, "conference": banked.get("conference"),
                      "wins": banked.get("wins", 0) + extra[0],
                      "losses": banked.get("losses", 0) + extra[1],
                      "ties": banked.get("ties", 0) + extra[2],
                      "projected_wins": round(row["projected_wins"] + extra[0], 1)})
    return {
        "season": season, "n_sims": projection["n_sims"], "unplayed": projection["unplayed"],
        "as_of": as_of, "ranking": RANKING_LABEL,
        "teams": still_playing_for_something(teams, counts),
    }


def still_playing_for_something(teams: list[dict], counts: dict) -> list[dict]:
    """The rows that belong on the page.

    A table of 136 rows where 60 of them read 0.0% everywhere is a longer page
    saying less, so a team with no path to its conference title or to the field
    is left out.

    Decided on the TALLIES rather than on the published percentages. A
    percentage is a rounded number and a rounded number can be zero while the
    thing it describes is not: a team that reached the field in three of
    10,000 simulated seasons has something to play for, and dropping it here
    is how the page's own "<0.1%" case became unreachable.
    """
    return [t for t in teams
            if counts[t["team"]]["playoff"] or counts[t["team"]]["conference_title"]]


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--db", default="db/league.db")
    p.add_argument("--draw-seed", type=int, default=1)
    p.add_argument("--sims", type=int, default=10000)
    p.add_argument("--out", default="ui/dashboard_data.json")
    p.add_argument("--projection-sims", type=int, default=10000,
                   help="simulated seasons behind the rest-of-season projection "
                        "(0 skips it; a projection is only built for a season still "
                        "being played)")
    args = p.parse_args()

    team_ratings = load_csv_by_year("team_ratings_by_season.csv", "season_year")
    team_rolling = load_csv_by_year("team_coeff_5yr.csv", "end_year")
    conf_ratings = load_csv_by_year("conference_ratings_by_season.csv", "season_year")
    conf_rolling = load_csv_by_year("conference_coeff_5yr.csv", "end_year")
    team_elo = load_elo_by_season(args.db)

    membership_years = years_with_membership_data(args.db)
    # Read once: the same version labels the exported bonus magnitudes and selects
    # the rollup rows, so the two can never describe different formulas.
    coe2_bonuses = build_coe2_bonuses()

    def top(rows, key, n=None):
        rows_sorted = sorted(rows, key=lambda r: -float(r[key]))
        return rows_sorted if n is None else rows_sorted[:n]

    teams = build_team_index(args.db)
    out = {
        "team_merits_by_year": build_team_merits(teams, coe2_bonuses["version"]),
        "years_all": sorted(team_ratings.keys()),
        "years_playoff": membership_years,
        "team_ratings_by_year": {
            str(y): [{"team": r["team_name"], "rating": round(float(r["rating"]), 3)} for r in top(rows, "rating")]
            for y, rows in team_ratings.items()
        },
        "team_rolling_by_year": {
            str(y): [{"team": r["team_name"], "coeff_5yr": round(float(r["coeff_5yr"]), 3)} for r in top(rows, "coeff_5yr")]
            for y, rows in team_rolling.items()
        },
        "team_elo_by_year": {
            str(y): rows for y, rows in team_elo.items()
        },
        "current_hfa": build_current_hfa(args.db),
        "conference_elo_by_year": build_conference_elo_by_year(args.db, team_elo),
        "conference_ratings_by_year": {
            str(y): sorted(
                [{"conference": r["conference_name"], "rating": round(float(r["rating"]), 3)} for r in rows],
                key=lambda x: -x["rating"],
            )
            for y, rows in conf_ratings.items()
        },
        "conference_rolling_by_year": {
            str(y): sorted(
                [{"conference": r["conference_name"], "coeff_5yr": round(float(r["coeff_5yr"]), 3)} for r in rows],
                key=lambda x: -x["coeff_5yr"],
            )
            for y, rows in conf_rolling.items()
        },
        "playoff_by_year": {},
        # Team-page router data (Milestone 1). Keyed by stable team_id; the
        # existing name-keyed exports above are left as-is.
        "teams": teams,
        "team_records_by_year": load_team_records_by_year(args.db),
        # The same seasons, counted over the games no rating ever saw. Kept as a
        # separate key rather than folded into the records above, because every
        # other number keyed by team and season on this site is computed from
        # the rated set and these two must never be read as one.
        "non_fbs_records_by_year": load_non_fbs_records_by_year(args.db),
        # Milestone 3: not-yet-final games with Elo predictions from the engine's
        # own functions, plus the current Elo board they're based on.
        "upcoming": _build_upcoming(args.db),
        # Which bowl each bowl game IS, and the mark that says so, from the
        # provider's own notes field. See src/bowl_marks.py for why the match
        # is never on the venue and why the artwork is dated.
        "bowls": _build_bowls(args.db),
        # Milestone 4 (homepage): conference leaderboard in the exact order that
        # sets playoff bids -- the same load_conference_coe_rank() the playoff
        # field uses, so defunct conferences can never appear.
        "conference_board": build_conference_board(args.db, membership_years),
        # CoE 2.0 conference five-season (entering) values + the bonus magnitudes
        # those totals were built with (ENG-14). Embedded rather than lazy-loaded
        # because both the rankings tab and the conference page need it, and it is
        # a few hundred rows. The live playoff model still runs on CoE v1; these
        # two must stay visibly separate, which is why they have separate keys.
        "conference_coe2_5yr_by_year": build_conference_coe2_5yr(args.db, coe2_bonuses["version"]),
        "coe2_bonuses": coe2_bonuses,
    }

    usable_years = []
    for year in membership_years:
        print(f"Building playoff data for {year}...")
        try:
            out["playoff_by_year"][str(year)] = build_playoff_data(
                args.db, year, args.draw_seed, args.sims
            )
            usable_years.append(year)
        except Exception as e:
            print(f"  SKIPPED {year}: {e!r} (membership present but field couldn't be built -- "
                  f"likely incomplete data for this year)")

    out["years_playoff"] = usable_years

    # Aggregate playoff appearances (and bye counts) across every simulated season
    appearances: dict[str, dict] = {}
    for year in usable_years:
        pf = out["playoff_by_year"][str(year)]
        for q in pf["field"]:
            rec = appearances.setdefault(q["team"], {"team": q["team"], "appearances": 0, "byes": 0, "years": []})
            rec["appearances"] += 1
            rec["years"].append(year)
            # A bye is now the top four seeds rather than a pot label.
            if q["seed"] <= pf["format"]["bye_seeds"]:
                rec["byes"] += 1

    out["playoff_appearances"] = sorted(
        appearances.values(), key=lambda r: (-r["appearances"], -r["byes"], r["team"])
    )

    # Milestone 5: latest AP / CFP releases for the current season (display only).
    out["polls"] = build_polls(args.db, out["upcoming"]["season"])

    # The rest of the season, played out. Everything above describes games that
    # have happened; this is the one export that describes games that have not.
    season = out["upcoming"]["season"]
    if args.projection_sims > 0:
        print(f"Projecting the rest of {season} ({args.projection_sims:,} simulated seasons)...")
        out["projection"] = build_projection(args.db, season, args.projection_sims)
        if out["projection"] is None:
            print(f"  {season} has no unplayed games -- no projection to publish.")
    else:
        out["projection"] = None

    out_path = Path(args.out)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(out, indent=None, separators=(",", ":")))
    print(f"\nWrote {out_path} ({out_path.stat().st_size:,} bytes)")


if __name__ == "__main__":
    main()
