#!/usr/bin/env python3
"""
Build ui/dashboard.html from ui/dashboard_shell.html and the static exports.
Ratings and manifest data are embedded; navigation, logos, team histories,
conference histories and season game files remain separate assets served beside
the page.

Normal build: regenerate exports from an existing league database, export logo
files from the committed dated-logo sources, and render the dashboard.
UI preview: use --reuse-exports to render only, without recomputing model data.
Run from the repository root.

Usage:
    python build_dashboard.py --draw-seed 1
    python build_dashboard.py --reuse-exports
"""
from __future__ import annotations

import argparse
import hashlib
import os
import subprocess
import sys
from pathlib import Path

SHELL_PATH = Path("ui/dashboard_shell.html")
DATA_PATH = Path("ui/dashboard_data.json")
OUT_PATH = Path("ui/dashboard.html")
CONFERENCE_PAGES_PATH = Path("ui/data/conference_pages.js")
LOGO_MANIFEST_PATH = Path("ui/logo_manifest.json")
TEAM_BRAND_COLORS_PATH = Path("ui/team_brand_colors.json")
STATIC_MANIFEST_PATH = Path("ui/data/static_manifest.json")
NAVIGATION_PATH = Path("ui/navigation.js")
SEARCH_PATH = Path("ui/search.js")
STATS_PATH = Path("ui/stats.js")
GEOGRAPHY_PATH = Path("ui/geography.js")
LIVE_TEAMS_PATH = Path("ui/live_teams.js")
FAVORITES_PATH = Path("ui/favorites.js")
# The game-page helpers, shared with the other three league pages.
GAME_PAGE_JS_PATH = Path("ui/game_page.js")
# The share card -- the picture a reader sends to a friend -- and the button
# that draws it. Shared with the other three league pages, which link them
# directly; see ui/share_card.js.
SHARE_CARD_JS_PATH = Path("ui/share_card.js")
SHARE_BUTTON_JS_PATH = Path("ui/share_button.js")
TEAM_PAGE_CSS_PATH = Path("ui/team_page.css")
TEAM_MODERN_CSS_PATH = Path("ui/team-modern.css")
# The masthead -- frame, wordmark, mark, league pills, nav, search, freshness
# line -- shared with ui/nfl.html, ui/nba.html and ui/basketball.html, which
# link it directly. It used to be inline in the shell, which is how the other
# three leagues came to have none of it.
SITE_SHELL_CSS_PATH = Path("ui/site_shell.css")
# One table style for all four leagues: the dense board the three hand-written
# pages already drew, in place of this page's bordered, zebra-striped grid.
SITE_TABLES_CSS_PATH = Path("ui/site_tables.css")
SITE_LINKS_CSS_PATH = Path("ui/site_links.css")
# The rating as the typography: the tile the football team header already
# drew, and the anchor number of a board row, named once for all four.
SITE_RATING_CSS_PATH = Path("ui/site_rating.css")
# The game-page design, shared with ui/nfl.html, ui/nba.html and
# ui/basketball.html so the four leagues cannot drift apart.
GAME_PAGE_CSS_PATH = Path("ui/game_page.css")
SCOUTING_PATH = Path("ui/data/scouting")


def live_feed_url() -> str:
    """The scoreboard URL to bake into the page, from LIVE_FEED_URL.

    Empty by default, which leaves the page reading its committed snapshot.
    A deployment that publishes the scoreboard somewhere with a real
    scheduler sets this instead; docs/live-score-delivery.md has the
    contract the endpoint must meet.
    """
    url = os.environ.get("LIVE_FEED_URL", "").strip()
    if not url:
        return ""
    if not url.startswith("https://"):
        # http:// would be blocked as mixed content on the published site, and
        # a relative value would silently resolve against ui/ and look fine in
        # one place while breaking in another. Fail the build instead.
        raise SystemExit(f"LIVE_FEED_URL must be an absolute https:// URL, got {url!r}")
    if "'" in url or "\\" in url:
        # It is substituted into a single-quoted JavaScript string literal.
        raise SystemExit("LIVE_FEED_URL must not contain a quote or a backslash")
    return url


# The order is the order they are linked in: site_shell.css carries the
# masthead, game_page.css the design shared with the other league pages, and
# team-modern.css may refine it, which is the order they had when all three
# were inline in the shell.
# team_page.css BEFORE team-modern.css: the shared hero is the base and
# football's own meters refine it, so the refinement must win on link order.
STYLESHEETS = (SITE_SHELL_CSS_PATH, SITE_TABLES_CSS_PATH, SITE_LINKS_CSS_PATH,
               SITE_RATING_CSS_PATH, GAME_PAGE_CSS_PATH,
               TEAM_PAGE_CSS_PATH, TEAM_MODERN_CSS_PATH)


def stylesheet_links() -> str:
    """Every stylesheet, linked with the hash of its own bytes.

    The hash is not decoration. The service worker serves an unversioned
    asset stale-while-revalidate, so a cached stylesheet can outlive the page
    that depends on it and the reader gets an unstyled panel.
    """
    return "\n".join(
        f'<link rel="stylesheet" href="{path.name}'
        f'?v={hashlib.sha256(path.read_bytes()).hexdigest()[:12]}">'
        for path in STYLESHEETS)


def render_from_exports() -> None:
    """Render the template from existing exports, without touching model data."""
    from src.export_team_identities import export
    export()
    required = [SHELL_PATH, DATA_PATH, CONFERENCE_PAGES_PATH, LOGO_MANIFEST_PATH,
                TEAM_BRAND_COLORS_PATH,
                STATIC_MANIFEST_PATH, NAVIGATION_PATH, SEARCH_PATH, STATS_PATH, GEOGRAPHY_PATH, LIVE_TEAMS_PATH,
                FAVORITES_PATH, GAME_PAGE_JS_PATH,
                SHARE_CARD_JS_PATH, SHARE_BUTTON_JS_PATH, TEAM_MODERN_CSS_PATH,
                TEAM_PAGE_CSS_PATH,
                GAME_PAGE_CSS_PATH, SITE_SHELL_CSS_PATH,
                SITE_TABLES_CSS_PATH, SITE_LINKS_CSS_PATH, SITE_RATING_CSS_PATH]
    missing = [str(path) for path in required if not path.exists()]
    if missing:
        raise SystemExit("Missing dashboard inputs: " + ", ".join(missing) +
                         ". Run the normal build to generate exports first.")
    final = (SHELL_PATH.read_text(encoding="utf-8")
             .replace("__DATA_JSON__", DATA_PATH.read_text(encoding="utf-8"))
             .replace("__LOGO_MANIFEST_JSON__", LOGO_MANIFEST_PATH.read_text(encoding="utf-8"))
             .replace("__TEAM_BRAND_COLORS_JSON__", TEAM_BRAND_COLORS_PATH.read_text(encoding="utf-8"))
             .replace("__STATIC_MANIFEST_JSON__", STATIC_MANIFEST_PATH.read_text(encoding="utf-8"))
             .replace("__CONFERENCE_PAGES_VERSION__", hashlib.sha256(CONFERENCE_PAGES_PATH.read_bytes()).hexdigest()[:12])
             .replace("__NAVIGATION_VERSION__", hashlib.sha256(NAVIGATION_PATH.read_bytes()).hexdigest()[:12])
             .replace("__LIVE_TEAMS_VERSION__", hashlib.sha256(LIVE_TEAMS_PATH.read_bytes()).hexdigest()[:12])
             .replace("__GEOGRAPHY_VERSION__", hashlib.sha256(GEOGRAPHY_PATH.read_bytes()).hexdigest()[:12])
             .replace("__STATS_VERSION__", hashlib.sha256(STATS_PATH.read_bytes()).hexdigest()[:12])
             .replace("__SEARCH_VERSION__", hashlib.sha256(SEARCH_PATH.read_bytes()).hexdigest()[:12])
             .replace("__FAVORITES_VERSION__", hashlib.sha256(FAVORITES_PATH.read_bytes()).hexdigest()[:12])
             .replace("__GAME_PAGE_VERSION__", hashlib.sha256(GAME_PAGE_JS_PATH.read_bytes()).hexdigest()[:12])
             .replace("__SHARE_CARD_VERSION__", hashlib.sha256(SHARE_CARD_JS_PATH.read_bytes()).hexdigest()[:12])
             .replace("__SHARE_BUTTON_VERSION__", hashlib.sha256(SHARE_BUTTON_JS_PATH.read_bytes()).hexdigest()[:12])
             # Empty unless a deployment sets it, which keeps the page on the
             # committed snapshot. See docs/live-score-delivery.md.
             .replace("__LIVE_FEED_URL__", live_feed_url()))
    final = final.replace("</head>", stylesheet_links() + "\n</head>", 1)
    # SORTED. `glob` returns filesystem order, so this dict came out in a
    # different order on different machines and `ui/dashboard.html` -- which
    # is committed -- churned by a line for no reason at all.
    versions = ({p.stem: hashlib.sha256(p.read_bytes()).hexdigest()[:12]
                 for p in sorted(SCOUTING_PATH.glob("*.js"))}
                if SCOUTING_PATH.exists() else {})
    final = final.replace("__SCOUTING_VERSIONS__", __import__("json").dumps(versions))
    # WRITTEN ATOMICALLY, because six test files build this page at module
    # load while nine read it, and `node --test` runs files in PARALLEL: a
    # reader caught the file MID-WRITE and two unrelated tests failed on two
    # consecutive runs of main, each passing on its own. A rename within the
    # directory is atomic on POSIX, so a reader sees either the whole previous
    # page or the whole new one, and every one of those builds writes the same
    # bytes. Not NamedTemporaryFile: /tmp can be a different filesystem, and
    # os.replace across filesystems raises.
    scratch = OUT_PATH.with_name(f"{OUT_PATH.name}.{os.getpid()}.tmp")
    try:
        scratch.write_text(final, encoding="utf-8")
        os.replace(scratch, OUT_PATH)
    finally:
        if scratch.exists():
            scratch.unlink()
    print(f"\nBuilt {OUT_PATH} ({OUT_PATH.stat().st_size:,} bytes)")


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--db", default="db/league.db")
    p.add_argument("--draw-seed", type=int, default=1)
    p.add_argument("--sims", type=int, default=10000)
    p.add_argument("--reuse-exports", action="store_true",
                   help="Preview UI changes using existing exports; do not rebuild the database or data.")
    args = p.parse_args()

    if args.reuse_exports:
        render_from_exports()
        return

    subprocess.run(
        [sys.executable, "src/export_dashboard_data.py", "--db", args.db,
         "--draw-seed", str(args.draw_seed), "--sims", str(args.sims),
         "--out", str(DATA_PATH)],
        check=True,
    )
    # Conference-page data (Milestone E): members, historical CoE, external
    # performance. Loaded only when a conference page opens, and content-hashed
    # into the page for the same cache-pairing reason as the other lazy exports.
    subprocess.run(
        [sys.executable, "src/export_conference_pages.py", "--db", args.db, "--out", str(CONFERENCE_PAGES_PATH)],
        check=True,
    )
    # Logos as static files + a small manifest (data foundation step) instead of
    # ~7 MB of base64 embedded in the page.
    subprocess.run([sys.executable, "src/export_logo_files.py"], check=True)
    # Head-coach metrics against the Elo expectation (v0.1.1 phase 5). Here, not
    # in run_pipeline.py, because it reads elo_game_history: the pipeline runs
    # before build_elo.py, and a coach page exported ahead of the ratings would
    # show every season as unmeasured. Before export_static_data.py, which is
    # what exports the people pages that read these rows.
    subprocess.run([sys.executable, "src/build_coach_metrics.py", "--db", args.db], check=True)
    # The research model's per-game awards, for the Schedule tab's display
    # column. Here rather than in run_pipeline.py only to keep it beside the
    # other pre-export builders -- it reads nothing but `games`, so unlike the
    # coach metrics above it does not depend on build_elo.py having run. It
    # must precede export_static_data.py, which is what writes the team-page
    # shards that carry the award. Nothing that computes a rating reads it.
    subprocess.run([sys.executable, "src/build_bowling_merits.py", "--db", args.db], check=True)
    # Per-season game files + search index, loaded on demand (data foundation step).
    subprocess.run([sys.executable, "src/export_static_data.py", "--db", args.db], check=True)
    # Research splits enter only an in-memory copy, never production Elo/Merits.
    subprocess.run(
        [sys.executable, "src/export_descriptive_site_assets.py", "--db", args.db],
        check=True,
    )
    render_from_exports()
    print("Open ui/dashboard.html, or publish it together with its neighboring static assets.")


if __name__ == "__main__":
    main()
