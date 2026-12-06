from fractions import Fraction

from scripts.audit_nba_ean_inputs import sample_floor, sustained_bounds


def test_sustained_lower_and_upper_enclose_unknown_eligibility_and_grades():
    participation, low, high = sustained_bounds(70, 82, 50, 20, 22, 3)
    assert participation == Fraction(35, 41)
    for missing_eligible in range(4):
        for missing_elite in range(missing_eligible + 1):
            for known_elite in range(20, 23):
                exact = 60 * participation + 40 * Fraction(known_elite + missing_elite, 50 + missing_eligible)
                assert low <= exact <= high


def test_rare_event_sample_floor_uses_the_adjusted_tail_gate():
    probability, sample = sample_floor()
    assert (1 - probability) ** sample <= 0.05
    assert (1 - probability) ** (sample - 1) > 0.05


def season_fixture():
    """Two clubs, two games, five players a side at a full forty-eight."""
    schedule, grades = [], []
    for game in ("g1", "g2"):
        schedule.append(dict(game_id=game, game_type="regular_season",
                             home_team_id="h", away_team_id="a"))
        for team in ("h", "a"):
            for slot in range(5):
                player = f"{team}{slot}"
                grades.append(dict(
                    game_id=game, player_id=player, team_id=team,
                    home=(team == "h"), played=True, seconds_played=2880,
                    o_net_pts=20 if player == "h0" else 0, d_net_pts=0,
                    o_team_poss=90, d_team_poss=90))
    ranked = [dict(season="2026", nba_id="h0", games="2", overall_rank="1"),
              dict(season="2026", nba_id="a0", games="2", overall_rank="2")]
    return schedule, grades, ranked


def test_the_ceiling_is_the_scorer_s_own_eas_with_rarity_at_its_maximum():
    """No second copy of the weights: the audit asks PR #215's evaluator."""
    from src.nba import ean
    from src.nba.titles import ean_norm
    from scripts.audit_nba_ean_inputs import inputs

    rows = {row["nba_id"]: row for row in inputs(*season_fixture())}
    assert set(rows) == {"h0", "a0"}
    for player, row in rows.items():
        expected = ean.evaluate(ean.Candidate(
            player, 2026, "regular", ean_norm.UNSCORED_PROFILE,
            ean_norm.PERFECT_RARITY, row["impact"], row["sustained_upper"],
            row["participation"], True))
        assert row["score_ceiling"] == round(expected.eas, 6)
        assert row["potentially_meets_nonrarity_gates"] == (
            expected.decision == ean.Decision.QUALIFIED)
    assert rows["h0"]["potentially_meets_nonrarity_gates"] is True
    assert rows["a0"]["potentially_meets_nonrarity_gates"] is False


def test_the_gates_come_from_the_scorer_s_config_and_are_not_restated():
    """Move the scorer's impact minimum and the audit's verdict follows."""
    from src.nba import ean
    from src.nba.titles import ean_norm
    from scripts.audit_nba_ean_inputs import inputs

    fixture = season_fixture()
    before = {row["nba_id"]: row["potentially_meets_nonrarity_gates"]
              for row in inputs(*fixture)}
    assert before["h0"] is True
    original = ean_norm.CONFIG
    try:
        ean_norm.CONFIG = ean.EANConfig(impact_min=101)
        after = {row["nba_id"]: row["potentially_meets_nonrarity_gates"]
                 for row in inputs(*fixture)}
    finally:
        ean_norm.CONFIG = original
    assert after["h0"] is False


def test_a_ceiling_is_never_a_norm_while_rarity_is_unscored():
    from scripts.audit_nba_ean_inputs import inputs

    for row in inputs(*season_fixture()):
        assert row["decision"] == "INSUFFICIENT_DATA"
        assert row["reason"] == "rarity_profile_and_tail_model_unvalidated"
