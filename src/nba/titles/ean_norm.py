"""The GM layer's use of PR #215's EAN evaluator.

`src/nba/ean.py` is a verbatim copy of `research/ean-v03-scoring` at
c0f94c3fdbeee3fc25187bb12136f6439412dab9. Nothing in this module edits
it, so that draft can still merge without a conflict. Two things the GM
ledger needs that the draft does not give:

RARITY IS UNSCORED on every measured season, so the input audit asks
what a season would reach if rarity were perfect. That question is the
draft's own `evaluate` with rarity at its maximum: the EAS it returns is
the ceiling, and its decision says whether the four gates that do not
read rarity could be met. Asking it this way means the weights and the
thresholds live in one place -- the draft's `EANConfig` -- instead of
being restated beside every diagnostic.

THE FIRST QUALIFYING SEASON is what a ledger records, because a norm is
earned when it is first earned. The draft's `career_recipients` ranks on
EAS, which is right for its own report and wrong here, so
`first_qualifying` is a separate selector over the same rows.

The audit measures its inputs as exact `Fraction`s and the shared
evaluator totals them in float, because its weights are floats. The
difference is at the last bit of a diagnostic that asks whether a season
could conceivably pass, and reusing the evaluator is worth it.
"""

from src.nba import ean

SCOPE = "regular"
PERFECT_RARITY = 100
UNSCORED_PROFILE = "unscored"

# The draft's frozen thresholds and weights, in one place. Resolved
# INSIDE ceiling(), never as a default argument, so that a test can put
# another config here and see the audit follow it.
CONFIG = ean.EANConfig()

# What every measured season still comes out as. Rarity needs a validated
# tail model; see reports/nba_titles/ean/README.md.
UNSCORED_RARITY = ean.Result(
    ean.Decision.INSUFFICIENT_DATA, None,
    "rarity_profile_and_tail_model_unvalidated")


def ceiling(player_id, season, *, impact, sustained, participation,
            achievement_profile=UNSCORED_PROFILE, coverage_tier="UNKNOWN",
            config=None):
    """Evaluate one season with rarity at its maximum.

    Returns the draft's own `Result`. Its `eas` is the optimistic ceiling
    and `decision` is QUALIFIED only where the non-rarity gates could all
    be met, which is a statement about the ceiling and never a norm.
    """
    candidate = ean.Candidate(
        player_id=str(player_id), season=int(season), scope=SCOPE,
        achievement_profile=achievement_profile, rarity=PERFECT_RARITY,
        impact=impact, sustained=sustained, participation=participation,
        data_validated=True, coverage_tier=coverage_tier)
    return ean.evaluate(candidate, config if config is not None else CONFIG)


def first_qualifying(rows):
    """Earliest qualifying season per player, ties on the higher EAS.

    `rows` are `(Candidate, Result)` pairs, as `ean.career_recipients`
    takes them. Returns `{player_id: (Candidate, Result)}`.
    """
    winners = {}
    for candidate, result in rows:
        if result.decision != ean.Decision.QUALIFIED:
            continue
        rank = (candidate.season, -result.eas, candidate.achievement_profile)
        prior = winners.get(candidate.player_id)
        if prior is None or rank < prior[0]:
            winners[candidate.player_id] = (rank, candidate, result)
    return {player: (item[1], item[2])
            for player, item in sorted(winners.items())}
