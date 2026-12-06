#!/usr/bin/env python3
"""
Runs the ENTIRE College Football Coefficient pipeline in one command,
from a clean bootstrap through a full playoff bracket draw for one
season. This replaces ~30 manual commands with one script.

What it does, in order:
  1. Bootstraps db/league.db from the backup DB + schema (skipped if
     db/league.db already exists, unless --force)
  2. Applies the standings schema + v_games_enriched view
  3. Loads all games CSVs (data/raw/games_2010.csv .. games_2025.csv)
  4. Patches known conference-membership gaps (Miami (FL), FAU, etc.)
  5. Runs the iterative rating model (team + conference ratings, all
     years) -- writes data/processed/*.csv
  6. Computes conference team records and derives conference standings
     for every season 2014-2025 (the years with membership data)
  7. Builds and prints the playoff field + Round-of-24 bracket draw
     for one season (--year, default 2025)

Usage:
    python run_pipeline.py                      # full run, playoff field for 2025
    python run_pipeline.py --year 2014           # full run, playoff field for 2014
    python run_pipeline.py --force               # wipe db/league.db and rebuild from scratch
    python run_pipeline.py --skip-load           # if db/league.db is already fully loaded,
                                                  # skip straight to ratings + playoff field
    python run_pipeline.py --draw-seed 7         # use a specific bracket draw seed
"""
from __future__ import annotations

import argparse
import subprocess
import sys
from pathlib import Path

import datetime

DB_PATH = Path("db/league.db")
BACKUP_PATH = Path("db/league_backup_before_playoff_migration.db")
CURRENT_YEAR = datetime.date.today().year
# Team RATINGS only need game results, not conference membership -- so this
# can go back much further than MEMBERSHIP_SEASONS below, which is bounded
# by when real conference-membership data actually exists (2014-). Extended
# to 1980 once tie-handling was solved (see build_elo.py's run_elo() and
# build_hybrid_coefficients.py's tie_game_coe() -- NCAA football had no
# overtime rule until 1996, so pre-1996 games can genuinely end in a tie,
# which the Elo/hybrid layers now handle correctly instead of just
# assuming ties can't happen). fetch_cfbd_games.py will just return fewer
# rows for thinner years rather than erroring, so this is safe to try
# further back if you're curious.
EARLIEST_GAME_YEAR = 1980
SEASONS = list(range(EARLIEST_GAME_YEAR, CURRENT_YEAR + 1))
# Extended from 2014 to 1980 once conference membership could be DERIVED
# directly from real historical games (CFBD's /games endpoint carries
# home_conference/away_conference on every game, confirmed populated
# with zero gaps back to 1980 -- see src/derive_membership_from_games.py).
# 2014-2013 previously used an explicit external membership source;
# that data is left as-is, only 1980-2013 is newly derived.
EARLIEST_MEMBERSHIP_YEAR = 1980
MEMBERSHIP_SEASONS = list(range(EARLIEST_MEMBERSHIP_YEAR, CURRENT_YEAR + 1))


def run(cmd: list[str], label: str) -> None:
    print(f"\n>>> {label}")
    print(f"    $ {' '.join(cmd)}")
    result = subprocess.run(cmd)
    if result.returncode != 0:
        print(f"\nFAILED at step: {label}")
        sys.exit(result.returncode)


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--year", type=int, default=2025, help="Season to build the playoff field/bracket for")
    p.add_argument("--draw-seed", type=int, default=1, help="Bracket draw seed (reproducible)")
    p.add_argument("--force", action="store_true", help="Delete db/league.db and rebuild from scratch")
    p.add_argument("--skip-load", action="store_true", help="Skip bootstrap/schema/game-loading steps entirely")
    args = p.parse_args()

    python = sys.executable

    if args.force and DB_PATH.exists():
        print(f">>> --force: removing {DB_PATH}")
        DB_PATH.unlink()

    if not args.skip_load:
        if not DB_PATH.exists():
            if not BACKUP_PATH.exists():
                sys.exit(f"ERROR: {BACKUP_PATH} not found -- can't bootstrap without it.")
            run(
                [python, "src/bootstrap_league_db.py", "--backup", str(BACKUP_PATH), "--out", str(DB_PATH)],
                "Bootstrap db/league.db (teams, aliases, membership)",
            )
        else:
            print(f"\n>>> {DB_PATH} already exists, skipping bootstrap (use --force to rebuild)")

        run(
            [
                python,
                "-c",
                "import sqlite3; c=sqlite3.connect('db/league.db'); "
                "c.executescript(open('sql/standings_tables.sql').read()); "
                "c.executescript(open('sql/views/v_games_enriched.sql').read()); "
                "c.commit(); print('Applied standings schema + view')",
            ],
            "Apply standings schema + v_games_enriched view",
        )

        for year in SEASONS:
            csv_path = Path(f"data/raw/games_{year}.csv")
            if csv_path.exists():
                run([python, "src/load_games.py", str(csv_path)], f"Load games: {year}")

        # The 1869-1979 archive, which is committed rather than fetched:
        # api.collegefootballdata.com is unreachable from the containers
        # this repository is worked in, and the seasons do not change.
        # Only its rateable rows reach the games table.
        if Path("data/raw/historical").exists():
            run([python, "src/load_historical_games.py", "--db", str(DB_PATH)],
                "Load historical games: 1869-1979")

        # Games against opponents this project does not hold go to their own
        # non_fbs_games table, which no rating engine reads -- that is the
        # whole point of the separate table. Loaded after games so the
        # one-known-one-unknown check sees the full teams list.
        for fcs_path in sorted(Path("data/raw").glob("fcs_games_*.csv")):
            year = fcs_path.stem.replace("fcs_games_", "")
            run([python, "src/load_fcs_games.py", year, "--db", str(DB_PATH),
                 "--csv", str(fcs_path)], f"Load non-FBS games: {year}")

        # Games still to come against an opponent no rating holds. Their own
        # table again, and loaded after games so a fixture that has since been
        # played is dropped rather than reported as still to come.
        for fcs_sched in sorted(Path("data/raw").glob("fcs_schedule_*.csv")):
            year = fcs_sched.stem.replace("fcs_schedule_", "")
            run([python, "src/load_fcs_schedule.py", year, "--db", str(DB_PATH),
                 "--csv", str(fcs_sched)], f"Load non-FBS schedule: {year}")

        # Not-yet-final games (Milestone 3) go to their own scheduled_games
        # table, which no rating engine reads. Loaded after games so any
        # game that has since been played is skipped.
        for sched_path in sorted(Path("data/raw").glob("schedule_*.csv")):
            run([python, "src/load_schedule.py", str(sched_path), "--db", str(DB_PATH)],
                f"Load schedule: {sched_path.stem.replace('schedule_', '')}")

        # AP / CFP polls (Milestone 5): display data only, read by no model.
        for rank_path in sorted(Path("data/raw").glob("rankings_*.csv")):
            run([python, "src/load_rankings.py", str(rank_path), "--db", str(DB_PATH)],
                f"Load AP/CFP rankings: {rank_path.stem.replace('rankings_', '')}")

        # Kickoff times: display data only (dates shown as US Eastern); read by no model.
        for ko_path in sorted(Path("data/raw").glob("kickoffs_*.csv")):
            run([python, "src/load_kickoffs.py", str(ko_path), "--db", str(DB_PATH)],
                f"Load kickoff times: {ko_path.stem.replace('kickoffs_', '')}")

        # CFBD advanced season stats (Milestone 7): display data only, read by no model.
        for adv_path in sorted(Path("data/raw").glob("advanced_*.csv")):
            run([python, "src/load_advanced.py", str(adv_path), "--db", str(DB_PATH)],
                f"Load advanced stats: {adv_path.stem.replace('advanced_', '')}")

        # PER-GAME advanced stats (EXP-03). Unlike the season file this IS model
        # input: the xSRDiff performance layer reads Success Rate from it. Absent,
        # build_elo.py takes its configured fallback for every game.
        for gadv_path in sorted(Path("data/raw").glob("game_advanced_*.csv")):
            run([python, "src/load_game_advanced.py", str(gadv_path), "--db", str(DB_PATH)],
                f"Load per-game advanced stats: {gadv_path.stem.replace('game_advanced_', '')}")

        # Drive-by-drive records: a game page's scoring summary, and the only
        # source of in-game score-and-clock states for the live win-probability
        # fit. Display and calibration data -- no rating engine reads it, and a
        # checkout with no drive archive runs this loop zero times.
        for drive_path in sorted(Path("data/raw/drives").glob("*.csv.gz")):
            run([python, "src/load_drives.py", str(drive_path), "--db", str(DB_PATH)],
                f"Load drives: {drive_path.name.split('.')[0]}")

        # Closing betting lines: the benchmark the ratings are measured against
        # on the Track Record page. Deliberately NOT a rating input -- a market
        # number that reached a rating would make the comparison meaningless --
        # and a checkout with no line archive runs this loop zero times.
        for line_path in sorted(Path("data/raw/lines").glob("*.csv.gz")):
            run([python, "src/load_lines.py", str(line_path), "--db", str(DB_PATH)],
                f"Load betting lines: {line_path.name.split('.')[0]}")

        run(
            [python, "src/patch_known_membership_gaps.py", "--db", str(DB_PATH)],
            "Patch known conference-membership gaps",
        )

        # People of the game: roster snapshots and head-coaching history. Display
        # data only -- no rating engine reads any of it. Both loaders are no-ops
        # when their snapshots have not been fetched yet (a fresh checkout has
        # none), so the pipeline runs identically with or without them.
        for roster_path in sorted(Path("data/raw/rosters").glob("*.json")):
            run([python, "src/load_rosters.py", str(roster_path), "--db", str(DB_PATH)],
                f"Load roster snapshot: {roster_path.stem}")

        # After the rosters, never before: a statistic attaches to a person by
        # athlete id, and the roster snapshots are what put those people in the
        # database. Loaded in the other order, every row would be unresolved.
        for stats_path in sorted(Path("data/raw/player_season_stats").glob("*.json*")):
            run([python, "src/load_player_season_stats.py", str(stats_path), "--db", str(DB_PATH)],
                f"Load season player statistics: {stats_path.stem}")

        coaches_path = Path("data/raw/coaches/coaches.json")
        if coaches_path.exists():
            run([python, "src/load_coaches.py", str(coaches_path), "--db", str(DB_PATH)],
                "Load head-coaching history")

        # Awards are loaded after the rosters for the same reason the statistics
        # are: a winner is resolved by name, team and season against the roster
        # rows, so nothing would resolve in the other order. A season before the
        # roster archive begins still loads -- the awards are recorded with the
        # winner's name and no person to link to, which is what the page shows.
        for awards_path in sorted(Path("data/raw/awards").glob("*.json*")):
            run([python, "src/load_player_awards.py", str(awards_path), "--db", str(DB_PATH)],
                f"Load award winners: {awards_path.name.split('.')[0]}")

        # Recruiting is loaded after coaches so a class and the coach who signed
        # it are both present; nothing here depends on that order, but reading
        # the pipeline in the order the join is made is worth the line.
        if list(Path("data/raw").glob("recruiting_*_*.csv")):
            run([python, "src/load_recruiting.py", "--db", str(DB_PATH)],
                "Load recruiting classes and recruits")

        # Returning production. Display only -- the Elo preseason step keeps its
        # flat offseason_retention and never reads this table. It loads after
        # the teams exist because it refuses an unresolvable school rather than
        # dropping the row: this feed is FBS-only, so a name that will not
        # resolve means the identity map is wrong.
        if list(Path("data/raw").glob("returning_production_*.csv")):
            run([python, "src/load_returning_production.py", "--db", str(DB_PATH)],
                "Load returning production")

        # The conventional team box score. After the games, because a row
        # whose game this database does not carry is skipped rather than
        # stored -- a total counted against no game would be counted against
        # nothing.
        if list(Path("data/raw").glob("game_team_stats_*.csv")):
            run([python, "src/load_game_team_stats.py", "--db", str(DB_PATH)],
                "Load team box scores")

        for snapshot_path in sorted(Path("data/raw").glob("membership_*.csv")):
            year_str = snapshot_path.stem.replace("membership_", "")
            if year_str.isdigit():
                run(
                    [python, "src/load_membership_snapshot.py", str(snapshot_path), "--db", str(DB_PATH), "--year", year_str],
                    f"Load committed membership snapshot: {year_str}",
                )
    else:
        print(">>> --skip-load: assuming db/league.db is already bootstrapped and loaded")

    # Physical venue data is display-only. The seed starts in 2026; older
    # home-team designations must not be turned into guessed stadiums.
    run([python, "src/build_stadiums.py", "--db", str(DB_PATH)],
        "Seed stadiums and conservatively resolve game venues")

    run([python, "src/build_coefficients.py"], "Compute iterative team + conference ratings (all years)")

    for year in MEMBERSHIP_SEASONS:
        run(
            [python, "src/coefficients/compute_conference_team_records.py", "--year", str(year), "--no-validation"],
            f"Compute conference team records: {year}",
        )
    for year in MEMBERSHIP_SEASONS:
        run(
            [python, "src/coefficients/derive_conference_standings_local.py", "--year", str(year)],
            f"Derive conference standings: {year}",
        )

    print(f"\n{'='*70}")
    print(f"PLAYOFF FIELD + BRACKET DRAW FOR {args.year}")
    print(f"{'='*70}")
    subprocess.run([python, "src/coefficients/select_playoff_field_v2.py", "--year", str(args.year)])
    subprocess.run(
        [python, "src/coefficients/draw_playoff_bracket_v2.py", "--year", str(args.year), "--draw-seed", str(args.draw_seed)]
    )

    print(f"\n{'='*70}")
    print("PIPELINE COMPLETE")
    print(f"{'='*70}")
    print("Outputs written to data/processed/:")
    print("  team_ratings_by_season.csv, team_coeff_5yr.csv,")
    print("  conference_ratings_by_season.csv, conference_coeff_5yr.csv")


if __name__ == "__main__":
    main()
