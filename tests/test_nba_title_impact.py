from fractions import Fraction

from src.nba.titles.impact import aggregate_games, competitive_ranks, inspect_games, qualifying_impact_paths


def test_rates_use_side_specific_season_exposure_and_exact_ties():
    games = [
        dict(o_net_pts=6, d_net_pts=-1, o_team_poss=50, d_team_poss=25),
        dict(o_net_pts=1, d_net_pts=5, o_team_poss=20, d_team_poss=75),
    ]
    assert aggregate_games(games) == (Fraction(10), Fraction(4))
    assert competitive_ranks({"a": Fraction(4), "b": Fraction(8),
                              "c": Fraction(4), "d": Fraction(3)}) == {
        "b": 1, "a": 2, "c": 2, "d": 4
    }


def test_game_audit_allows_zero_exposure_cameo_but_rejects_missing_team_minutes():
    schedule = [dict(game_id="g", game_type="regular_season", home_team_id=None, away_team_id=None)]
    grades = [dict(game_id="g", player_id=f"{team}{p}", team_id=team, home=(team == "h"),
                   played=True, seconds_played=2880, o_net_pts=0, d_net_pts=0,
                   o_team_poss=90, d_team_poss=90)
              for team in ("h", "a") for p in range(5)]
    grades.append(dict(grades[0], player_id="cameo", seconds_played=0,
                       o_team_poss=0, d_team_poss=0))
    games, _, rejected, repaired = inspect_games(schedule, grades)
    assert games["g"]["home_team_id"] == "h"
    assert repaired == {"g"}
    assert not rejected
    grades[0]["seconds_played"] -= 100
    assert inspect_games(schedule, grades)[2] == {"g": "team_minutes_disagree"}
    grades.append(grades[1])
    assert inspect_games(schedule, grades)[2] == {"g": "duplicate_player"}


def test_impact_paths_require_distinct_seasons_and_same_year_two_way_ranks():
    def rank(season, overall=1, offense=9, defense=8):
        return dict(season=season, overall_rank=overall, offense_rank=offense, defense_rank=defense)

    rows = [rank(y) for y in (2019, 2020, 2022, 2023)]
    rows.extend((rank(2024, overall=4, offense=11), rank(2025, defense=11), rank(2026, defense=15)))
    results = {(code, path): season for code, path, season, _ in qualifying_impact_paths(rows)}
    assert results["ASC", "first"] == 2022
    assert results["STD", "top_ten"] == 2026
    assert ("ASC", "consecutive_top_three") not in results
    assert ("CMP", "simultaneous_top_ten") not in results
    rows.append(rank(2021))
    results = {(code, path): season for code, path, season, _ in qualifying_impact_paths(rows)}
    assert results["ASC", "consecutive_top_three"] == 2023
    assert results["CMP", "simultaneous_top_ten"] == 2023


def test_season_totals_require_every_eligible_player_and_exclude_postseason():
    from src.nba.titles.impact import season_totals_trial

    schedule, logs = [], []
    for slot in range(0, 30, 2):
        game, home, away = str(slot), str(slot), str(slot + 1)
        schedule.append(dict(game_id=game, game_type="regular_season",
                             home_team_id=home, away_team_id=away))
        logs.extend(dict(game_id=game, player_id=team, team_id=team,
                         min=30 if team in {"0", "1"} else 8)
                    for team in (home, away))
    logs.append(dict(game_id="playoff", player_id="0", team_id="0", min=40))
    row = dict(season_type="regular_season", gp=1, min=29.5, o_net_pts=7, d_net_pts=2,
               o_team_poss=60, d_team_poss=60)
    totals = [dict(row, player_id="0"), dict(row, player_id="1", o_net_pts=8),
              dict(row, player_id="0", season_type="playoffs")]
    args = dict(participation=Fraction(7, 10), minutes=24)
    ranked, audit = season_totals_trial(2026, schedule, logs, totals, **args)
    assert [player["nba_id"] for player in ranked] == ["1", "0"]
    assert ranked[0]["games"] == 1
    assert ranked[0]["minutes"] == 30
    assert audit["largest_minutes_difference"] == 0.5
    totals[1]["gp"] = 2
    ranks, audit = season_totals_trial(2026, schedule, logs, totals, **args)
    assert not ranks
    assert audit["unresolved_nba_ids"] == "1"


def test_a_player_the_game_logs_omit_entirely_leaves_the_season_unresolved():
    """Both clubs still played every game, so only the totals can see him."""
    from src.nba.titles.impact import season_totals_trial

    schedule, logs = [], []
    for slot in range(0, 30, 2):
        game, home, away = str(slot), str(slot), str(slot + 1)
        schedule.append(dict(game_id=game, game_type="regular_season",
                             home_team_id=home, away_team_id=away))
        for team in (home, away):
            # Two players a club, so that dropping one leaves the club --
            # and therefore the game-log coverage check -- untouched.
            logs.append(dict(game_id=game, player_id=team, team_id=team,
                             min=30 if team in {"0", "1"} else 8))
            logs.append(dict(game_id=game, player_id=f"{team}b", team_id=team, min=8))
    row = dict(season_type="regular_season", gp=1, min=29.5, o_net_pts=7, d_net_pts=2,
               o_team_poss=60, d_team_poss=60)
    totals = [dict(row, player_id="0"), dict(row, player_id="1", o_net_pts=8)]
    args = dict(participation=Fraction(7, 10), minutes=24)
    ranked, audit = season_totals_trial(2026, schedule, logs, totals, **args)
    assert [player["nba_id"] for player in ranked] == ["1", "0"]
    assert audit["players_absent_from_game_logs"] == 0

    # The best player's appearances vanish while his season total stays.
    # Ranking the rest would publish a field one place too high.
    thinner = [entry for entry in logs if entry["player_id"] != "1"]
    ranked, audit = season_totals_trial(2026, schedule, thinner, totals, **args)
    assert ranked == []
    assert audit["players_absent_from_game_logs"] == 1
    assert audit["unresolved_nba_ids"] == "1"

    # A total too thin to have been eligible is an absence, not a gap.
    totals[1]["gp"] = 0
    ranked, audit = season_totals_trial(2026, schedule, thinner, totals, **args)
    assert [player["nba_id"] for player in ranked] == ["0"]
    assert audit["players_absent_from_game_logs"] == 0


def test_percentile_bounds_cover_all_possible_missing_appearances():
    from itertools import product
    from math import ceil

    from src.nba.titles.impact import campaign_status, percentile_bounds

    sample = [2, 4, 6, 8, 10]
    low, high = percentile_bounds(sample, 60, 2)
    assert (low, high) == (6, 10)
    for count in range(3):
        for values in product(range(-2, 14), repeat=count):
            completed = sorted([*sample, *values])
            cutoff = completed[ceil(Fraction(3, 5) * len(completed)) - 1]
            assert low <= cutoff <= high
    assert percentile_bounds(sample, 90, 2) == (10, None)
    assert percentile_bounds(sample, 90, 0) == (10, 10)
    assert campaign_status(8, 9, 9) == "insufficient_data"
    assert campaign_status(7, 8, 9) == "below_threshold"
    assert campaign_status(9, 10, 9) == "qualified"


def test_missing_sample_bound_needs_both_official_teams():
    from src.nba.titles.impact import missing_sample_bound

    game = {"g": dict(home_team_id="a", away_team_id="b")}
    rows = [dict(game_id="g", player_id=f"{team}{p}", team_id=team, min=48)
            for team in ("a", "b") for p in range(5)]
    assert missing_sample_bound({"g"}, game, rows) == 10
    assert missing_sample_bound({"g"}, game, rows[:-1]) is None
    assert missing_sample_bound({"g"}, game, [*rows, rows[0]]) is None
