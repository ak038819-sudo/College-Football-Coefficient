import sqlite3

import pytest

from scripts.build_nba_gm_review import build_roster, historical_evidence, supporting_ranks


def test_roster_uses_distinct_norms_and_never_blends_scenarios():
    historical = [
        dict(person_key="a", player="Old label", norm=norm,
             first_observed_qualifying_season=year, pathway=path)
        for norm, path, year in (("SOV", "two_mvp", 2020), ("CNS", "ten", 2022))
    ]
    crosswalk = [dict(nba_id="1", person_key="a", player="Player")]
    pathways = [
        dict(scenario=scenario, nba_id="1", player="Player", norm=norm, pathway=path,
             season=year, evidence_seasons="")
        for scenario, norm, path, year in (
            ("baseline", "ASC", "first", 2024),
            ("baseline", "ASC", "consecutive_top_three", 2025),
            ("lower_eligibility", "BAS", "top_five_impact", 2026),
            ("higher_eligibility", "STD", "top_ten", 2025),
        )
    ]
    roster, _, evidence, unresolved, counts = build_roster(historical, pathways, crosswalk)
    assert [(r["distinct_norms"], r["third_observed_norm_season"]) for r in roster] == [(3, 2024)]
    assert roster[0]["impact_only_norms"] == "ASC"
    assert roster[0]["review_status"] == "RESEARCH_ONLY"
    assert len(evidence) == 2
    assert not unresolved
    assert counts == dict(baseline=1, lower_eligibility=1, higher_eligibility=1)


def test_historical_evidence_uses_exact_run(tmp_path):
    path = tmp_path / "research.sqlite"
    with sqlite3.connect(path) as db:
        db.execute("""CREATE TABLE norm_evaluations (
            backtest_run_id, person_key, norm_code, pathway_code, evaluation_status,
            qualifying_season, model_version, calculated_value, evidence_reference)""")
        db.execute("INSERT INTO norm_evaluations VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                   ("right", "a", "SOV", "two_mvp", "QUALIFIED", 2020, "v1", "[2019,2020]", "{}"))
    route = dict(person_key="a", norm="SOV", pathway="two_mvp", first_observed_qualifying_season=2020)
    assert historical_evidence(path, "right", [route])[0]["observed_seasons"] == [2019, 2020]
    with pytest.raises(ValueError, match="disagrees"):
        historical_evidence(path, "wrong", [route])


def test_impact_review_checks_threshold_and_season():
    ranks = [dict(nba_id="1", season=year, overall_rank=1) for year in (2022, 2023, 2024)]
    route = dict(player="Player", nba_id="1", norm="ASC", pathway="first", season=2024,
                 evidence_seasons="2022;2023;2024")
    assert supporting_ranks([route], ranks)[0]["rank_evidence"] == ranks
    ranks[-1]["overall_rank"] = 2
    with pytest.raises(ValueError, match="Rank evidence disagrees"):
        supporting_ranks([route], ranks)
