"""Three-state, season-based GM evaluations for the award pathways."""

from dataclasses import dataclass

from .definitions import NORMS

QUALIFIED = "QUALIFIED"
NOT_QUALIFIED = "NOT_QUALIFIED"
INSUFFICIENT_DATA = "INSUFFICIENT_DATA"

MVP = "Most Valuable Player"
DPOY = "Defensive Player of the Year"
DEFENSE_FIRST = "All-Defensive First Team"
ALL_NBA_FIRST = "All-NBA First Team"
ALL_NBA = frozenset({ALL_NBA_FIRST, "All-NBA Second Team", "All-NBA Third Team"})
AWARD_START = {MVP: 1956, DPOY: 1983, DEFENSE_FIRST: 1969, **{award: 1947 for award in ALL_NBA}}
AWARD_START["All-NBA Third Team"] = 1989


@dataclass(frozen=True)
class Evaluation:
    status: str
    earned_season: int | None
    observed: tuple[int, ...]
    required: str


def decision(observed, possible, criteria, first_qualification):
    """Test the confirmed lower bound and the unresolved upper bound."""
    earned = first_qualification(*observed)
    if earned is not None:
        status = QUALIFIED
    elif first_qualification(*possible) is not None:
        status = INSUFFICIENT_DATA
    else:
        status = NOT_QUALIFIED
    seasons = tuple(sorted(set().union(*observed)))
    return Evaluation(status, earned, seasons, criteria)


def _counts(*minimums):
    def first(*seasons):
        if any(len(found) < minimum for found, minimum in zip(seasons, minimums)):
            return None
        return max(sorted(found)[minimum - 1] for found, minimum in zip(seasons, minimums))
    return first


def _consecutive(total, first_team):
    for start in sorted(total):
        window = set(range(start, start + 6))
        if window <= total and len(window & first_team) >= 3:
            return start + 5
    return None


def award_pathways(rows, career, covered, *, voting=None):
    """Evaluate from resolved rows and a coverage map of reviewed source seasons.

    Voting maps complete season results for this player to a rank or None.
    A missing map entry is unresolved. MVP winners independently establish rank 1.
    """
    career = set(career)
    voting = voting or {}
    by_award = {award: set() for award in AWARD_START}
    for row in rows:
        award = row["award"]
        season = row["season"]
        if award in AWARD_START and season >= AWARD_START[award]:
            by_award[award].add(season)

    def bounds(awards):
        known = set().union(*(by_award[award] for award in awards))
        unknown = set().union(*(
            {season for season in career if season >= AWARD_START[award]}
            - covered.get(award, set()) for award in awards
        ))
        return known, known | unknown

    mvp, possible_mvp = bounds({MVP})
    top_five = {season for season, rank in voting.items() if rank is not None and 1 <= rank <= 5} - mvp
    top_three = {season for season, rank in voting.items() if rank is not None and 1 <= rank <= 3} | mvp
    missing_votes = {season for season in career if season >= 1956} - voting.keys() - mvp

    def mvp_with_other_finishes(winners, finishes):
        # For the upper bound the same unresolved year cannot be both an MVP
        # and one of the three additional voting finishes.
        return min(
            (max(winner, sorted(finishes - {winner})[2])
             for winner in winners if len(finishes - {winner}) >= 3),
            default=None,
        )

    dpoy = bounds({DPOY})
    defense = bounds({DEFENSE_FIRST})
    selections = bounds(ALL_NBA)
    first_team = bounds({ALL_NBA_FIRST})
    inputs = {
        ("SOV", "two_mvp"): ((mvp,), (possible_mvp,), _counts(2)),
        ("SOV", "mvp_and_top_five"): (
            (mvp, top_five), (possible_mvp, top_five | missing_votes), mvp_with_other_finishes
        ),
        ("SOV", "top_three"): ((top_three,), (top_three | missing_votes | possible_mvp,), _counts(5)),
        ("BAS", "two_dpoy"): ((dpoy[0],), (dpoy[1],), _counts(2)),
        ("BAS", "five_first_defense"): ((defense[0],), (defense[1],), _counts(5)),
        ("CNS", "eight_and_four"): (
            (selections[0], first_team[0]), (selections[1], first_team[1]), _counts(8, 4)
        ),
        ("CNS", "ten"): ((selections[0],), (selections[1],), _counts(10)),
        ("CNS", "six_consecutive"): (
            (selections[0], first_team[0]), (selections[1], first_team[1]), _consecutive
        ),
    }
    return {
        (code, pathway): decision(known, possible, NORMS[code][2][pathway], predicate)
        for (code, pathway), (known, possible, predicate) in inputs.items()
    }


def evaluate_player(rows, career, covered, *, voting=None, championships=None, statistical_ranks=None):
    results = award_pathways(rows, career, covered, voting=voting)
    for code, path, minimum in (("SCR", "three_titles", 3), ("ARC", "two_titles", 2)):
        if championships and code in championships:
            earned, complete = championships[code]
            results[code, path] = decision(
                (earned,), (earned | (set(career) - complete),),
                NORMS[code][2][path], _counts(minimum),
            )
    for code, (ranks, complete) in (statistical_ranks or {}).items():
        titles, title_coverage = (championships or {}).get(code, (set(), set()))
        top_three = {season for season, rank in ranks.items() if rank <= 3} | titles
        unknown = set(career) - complete
        results[code, "top_three"] = decision(
            (top_three,), (top_three | unknown,), NORMS[code][2]["top_three"],
            _counts(8 if code == "SCR" else 6),
        )
        if code == "SCR":
            additional = set(ranks) - titles

            def combined(wins, finishes):
                # One season can fill only one of the seven required slots.
                for season in sorted(wins | finishes):
                    eligible_wins = {year for year in wins if year <= season}
                    eligible_finishes = {year for year in finishes if year <= season}
                    if (len(eligible_wins) >= 2 and len(eligible_finishes) >= 5
                            and len(eligible_wins | eligible_finishes) >= 7):
                        return season
                return None

            results[code, "titles_and_top_five"] = decision(
                (titles, additional),
                (titles | (set(career) - title_coverage), additional | (unknown - titles)),
                NORMS[code][2]["titles_and_top_five"], combined,
            )
    return {
        (code, pathway): results.get(
            (code, pathway), Evaluation(INSUFFICIENT_DATA, None, (), criteria)
        )
        for code, (_, _, paths) in NORMS.items()
        for pathway, criteria in paths.items()
    }


def aggregate(pathways):
    qualified = [(result.earned_season, key) for key, result in pathways.items()
                 if result.status == QUALIFIED]
    if qualified:
        season, key = min(qualified)
        return QUALIFIED, season, key
    if any(row.status == INSUFFICIENT_DATA for row in pathways.values()):
        return INSUFFICIENT_DATA, None, None
    return NOT_QUALIFIED, None, None
