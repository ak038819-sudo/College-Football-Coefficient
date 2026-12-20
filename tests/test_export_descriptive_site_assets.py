"""Protect truthful source-refresh fallback and nonmutating scouting exports."""
import ast
import csv
from pathlib import Path
from src.export_descriptive_site_assets import has_split_observations, SPLIT_COLUMNS


def test_missing_or_incomplete_refresh_is_not_used(tmp_path):
    missing = tmp_path / "missing.csv"
    assert not has_split_observations(missing)
    incomplete = tmp_path / "advanced.csv"
    incomplete.write_text("game_id,team,off_plays\n1,BYU,75\n")
    assert not has_split_observations(incomplete)


def test_complete_source_requires_all_six_actual_split_values(tmp_path):
    source = tmp_path / "game_advanced.csv"
    fields = ["game_id", "team"] + sorted(SPLIT_COLUMNS)
    with source.open("w", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=fields)
        writer.writeheader()
        row = {field: "0.5" for field in SPLIT_COLUMNS}
        writer.writerow({"game_id":"1","team":"BYU",**row})
    assert has_split_observations(source)
    with source.open("w", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=fields)
        writer.writeheader()
        writer.writerow({"game_id":"1","team":"BYU",**{field:"" for field in SPLIT_COLUMNS}})
    assert not has_split_observations(source)


# ---- which seasons the widened export even attempts -------------------------
#
# The scouting layer was pinned to 2025 and 2026 because those were the only
# seasons whose advanced archive carried play-type splits. The 2026-12-16
# backfill gave every season from 2001 those columns, so the pin became a
# season list with a measured floor under it.

import src.export_descriptive_site_assets as assets  # noqa: E402


def write_source(root, year, *, splits=True):
    path = root / f"game_advanced_{year}.csv"
    fields = ["game_id", "team"] + sorted(SPLIT_COLUMNS)
    with path.open("w", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=fields)
        writer.writeheader()
        writer.writerow({"game_id": "1", "team": "BYU",
                         **{f: ("0.5" if splits else "") for f in SPLIT_COLUMNS}})
    return path


def test_the_floor_is_the_season_the_provider_stops_covering(monkeypatch, tmp_path):
    """2008, measured: every season from it pairs 96.7% of eligible matchups
    or better, and 2007 falls to 90.2% with 2002 at 4.4%. A percentile built
    on two thirds of a season's matchups is not that season's percentile."""
    assert assets.FIRST_WIDE_SEASON == 2008
    assert assets.MIN_WIDE_PAIRED_FRACTION == 0.95


def test_only_seasons_whose_raw_file_has_splits_are_attempted(monkeypatch, tmp_path):
    """A checkout taken before the backfill must export exactly what it did
    before, rather than failing on files that carry no split columns."""
    raw = tmp_path / "data" / "raw"
    raw.mkdir(parents=True)
    write_source(raw, 2015)
    write_source(raw, 2016, splits=False)
    monkeypatch.chdir(tmp_path)
    assert assets.wide_seasons(2026) == (2015,)


def test_the_archived_seasons_are_never_attempted_twice(monkeypatch, tmp_path):
    """2025 and 2026 come from the verified snapshot path, which fails closed.
    Listing them again in the optional pass would export each one twice and
    let the second, unverified attempt win."""
    raw = tmp_path / "data" / "raw"
    raw.mkdir(parents=True)
    for year in (2024, 2025, 2026):
        write_source(raw, year)
    monkeypatch.chdir(tmp_path)
    assert assets.wide_seasons(2026) == (2024,)


def test_a_season_before_the_floor_is_not_attempted(monkeypatch, tmp_path):
    raw = tmp_path / "data" / "raw"
    raw.mkdir(parents=True)
    write_source(raw, 2007)
    write_source(raw, 2008)
    monkeypatch.chdir(tmp_path)
    assert assets.wide_seasons(2026) == (2008,)


def test_coverage_is_the_weakest_metric_not_the_average(monkeypatch):
    """A percentile table is only as covered as the thinnest row a reader can
    look at, so averaging a complete success-rate column with a half-empty
    explosiveness one would publish a figure nobody could act on."""
    monkeypatch.setattr(assets, "readiness_report", lambda *a, **k: {"seasons": {"2015": {"metrics": {
        "success_rate": {"paired_games": 100, "eligible_games": 100},
        "explosiveness": {"paired_games": 50, "eligible_games": 100}}}}})
    assert assets.paired_fraction(None, 2015) == 0.5


def test_a_metric_with_no_eligible_games_does_not_read_as_full_coverage(monkeypatch):
    """Dividing by zero is not 100%, and a metric nobody could be rated on
    must not raise the season's figure above its real one."""
    monkeypatch.setattr(assets, "readiness_report", lambda *a, **k: {"seasons": {"2015": {"metrics": {
        "success_rate": {"paired_games": 96, "eligible_games": 100},
        "unmeasured": {"paired_games": 0, "eligible_games": 0}}}}})
    assert assets.paired_fraction(None, 2015) == 0.96


def test_no_metrics_at_all_is_zero_coverage_and_so_is_skipped(monkeypatch):
    monkeypatch.setattr(assets, "readiness_report", lambda *a, **k: {"seasons": {}})
    assert assets.paired_fraction(None, 2015) == 0.0
    assert assets.paired_fraction(None, 2015) < assets.MIN_WIDE_PAIRED_FRACTION


# ---- a refused season must not stay on disk ---------------------------------
#
# Codex caught this on PR #297: the widened export SKIPS a season that misses
# the coverage bar, but all 19 season assets are COMMITTED, and
# `build_dashboard.py` builds `SCOUTING_VERSIONS` by globbing
# `ui/data/scouting/*.js` -- not from the dict `export` returns. So a refused
# season whose file survived the run stayed in the page's season picker and
# went on serving the data the gate had just turned down.

def test_a_season_the_run_refused_is_removed_from_the_asset_directory(tmp_path):
    for year in (2008, 2009, 2025, 2026):
        (tmp_path / f"{year}.js").write_text(f"window.x={year};\n")
    removed = assets.prune_unproduced_assets(
        tmp_path, {"2009": "aaaaaaaaaaaa", "2025": "b" * 12, "2026": "c" * 12})
    assert removed == ["2008"]
    assert sorted(p.name for p in tmp_path.glob("*.js")) == [
        "2009.js", "2025.js", "2026.js"]


def test_every_season_the_run_produced_survives_the_prune(tmp_path):
    for year in (2008, 2026):
        (tmp_path / f"{year}.js").write_text(f"window.x={year};\n")
    assert assets.prune_unproduced_assets(
        tmp_path, {"2008": "a" * 12, "2026": "b" * 12}) == []
    assert sorted(p.name for p in tmp_path.glob("*.js")) == ["2008.js", "2026.js"]


def test_the_export_prunes_before_it_returns(tmp_path):
    """The helper is only worth having if `export` actually calls it."""
    source = ast.parse(Path("src/export_descriptive_site_assets.py").read_text())
    export = next(n for n in source.body
                  if isinstance(n, ast.FunctionDef) and n.name == "export")
    called = [n.func.id for n in ast.walk(export)
              if isinstance(n, ast.Call) and isinstance(n.func, ast.Name)]
    assert "prune_unproduced_assets" in called
