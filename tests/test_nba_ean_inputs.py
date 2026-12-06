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
