"""The GM layer's selector over PR #215's evaluator, and its script."""

import json

from src.nba import ean
from src.nba.titles import ean_norm


def graded(player, season, eas, profile="scoring",
           decision=ean.Decision.QUALIFIED):
    candidate = ean.Candidate(player, season, "regular", profile,
                              100, 100, 100, 0.95, True, "A")
    return candidate, ean.Result(decision, eas, "fixture")


def test_the_ledger_records_the_first_qualifying_season_not_the_highest():
    """ean.career_recipients ranks on EAS; a ledger records when it was earned."""
    rows = [graded("p", 2016, 96.0), graded("p", 2019, 99.5)]
    assert ean_norm.first_qualifying(rows)["p"][0].season == 2016
    assert ean.career_recipients(rows)["p"][0].season == 2019


def test_the_order_rows_arrive_in_does_not_decide_it():
    rows = [graded("p", 2019, 99.5), graded("p", 2016, 96.0)]
    assert ean_norm.first_qualifying(rows)["p"][0].season == 2016


def test_two_profiles_in_one_season_break_on_the_higher_score_then_the_name():
    rows = [graded("p", 2016, 96.0, "assists"), graded("p", 2016, 97.0, "scoring")]
    first = ean_norm.first_qualifying(rows)["p"]
    assert first[0].achievement_profile == "scoring"
    assert first[1].eas == 97.0
    tied = [graded("p", 2016, 96.0, "scoring"), graded("p", 2016, 96.0, "assists")]
    assert ean_norm.first_qualifying(tied)["p"][0].achievement_profile == "assists"


def test_an_earlier_season_that_did_not_qualify_is_not_the_first_one():
    rows = [graded("p", 2016, 90.0, decision=ean.Decision.FAILED),
            graded("p", 2015, None, decision=ean.Decision.INSUFFICIENT_DATA),
            graded("p", 2019, 99.5)]
    assert ean_norm.first_qualifying(rows)["p"][0].season == 2019


def test_nobody_qualifying_is_an_empty_ledger_not_an_error():
    rows = [graded("p", 2016, 90.0, decision=ean.Decision.FAILED)]
    assert ean_norm.first_qualifying(rows) == {}


def test_each_player_gets_his_own_first_season():
    rows = [graded("a", 2016, 96.0), graded("a", 2019, 99.5),
            graded("b", 2021, 95.5), graded("b", 2018, 95.1)]
    first = ean_norm.first_qualifying(rows)
    assert {player: pair[0].season for player, pair in first.items()} == {
        "a": 2016, "b": 2018}


def test_the_ceiling_puts_rarity_at_its_maximum_and_claims_nothing_else():
    result = ean_norm.ceiling("p", 2026, impact=100, sustained=100,
                              participation=1)
    assert result.decision == ean.Decision.QUALIFIED
    assert result.eas == 100
    # The same season with rarity where it really stands: unscored.
    assert ean_norm.UNSCORED_RARITY.decision == ean.Decision.INSUFFICIENT_DATA
    assert ean_norm.UNSCORED_RARITY.eas is None


def test_a_failing_component_fails_the_ceiling_too():
    result = ean_norm.ceiling("p", 2026, impact=97, sustained=100,
                              participation=1)
    assert result.decision == ean.Decision.FAILED


def test_the_ceiling_scores_the_regular_season_because_that_is_all_215_validates():
    assert ean_norm.SCOPE == "regular"
    assert ean.evaluate(ean.Candidate("p", 2026, "playoffs", "scoring", 100,
                                      100, 100, 1, True)).decision == (
        ean.Decision.INSUFFICIENT_DATA)


def test_the_ported_script_runs_end_to_end(tmp_path):
    """A module nothing else invokes still needs one test that invokes it."""
    from scripts.backtest_ean import run

    rows = [
        dict(player_id="p", season=2016, scope="regular",
             achievement_profile="scoring", rarity=96, impact=100,
             sustained=100, participation=0.95, data_validated=True,
             coverage_tier="A"),
        dict(player_id="p", season=2019, scope="regular",
             achievement_profile="scoring", rarity=100, impact=100,
             sustained=100, participation=0.95, data_validated=True,
             coverage_tier="A"),
        dict(player_id="q", season=2020, scope="regular",
             achievement_profile="scoring", rarity=10, impact=10,
             sustained=10, participation=0.95, data_validated=True,
             coverage_tier="A"),
    ]
    path = tmp_path / "candidates.jsonl"
    path.write_text("\n".join(json.dumps(row) for row in rows) + "\n")
    report = run(path)
    assert report["candidate_count"] == 3
    assert report["qualified_candidate_count"] == 2
    assert report["certification_enabled"] is False
    # His later season scores higher, so the draft's own report keeps
    # 2019. The GM ledger keeps 2016, because a norm is earned when it is
    # first earned. Both read the same evaluated rows; this is the whole
    # difference between them.
    assert [row["season"] for row in report["recipients"]] == [2019]
    evaluated = [(ean.Candidate(**row), ean.evaluate(ean.Candidate(**row)))
                 for row in rows]
    assert ean_norm.first_qualifying(evaluated)["p"][0].season == 2016
