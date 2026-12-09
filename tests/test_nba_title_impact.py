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


# --- a season short of its own schedule ----------------------------------

def two_club_season(games=12, ungraded=()):
    """Twelve games between two clubs, five players a side at a full game.

    `ungraded` names games the schedule holds and no grade covers, which
    is the real defect in sixteen of the twenty-four stored seasons.
    """
    schedule, grades = [], []
    for number in range(games):
        game = f"g{number:02d}"
        schedule.append(dict(game_id=game, game_type="regular_season",
                             home_team_id="h", away_team_id="a"))
        if game in ungraded:
            continue
        for team in ("h", "a"):
            for slot in range(5):
                grades.append(dict(
                    game_id=game, player_id=f"{team}{slot}", team_id=team,
                    home=(team == "h"), played=True, seconds_played=2880,
                    # One man is the league's best, so a ranking has an
                    # order a reader can check.
                    o_net_pts=20 if f"{team}{slot}" == "h0" else 0,
                    d_net_pts=0, o_team_poss=90, d_team_poss=90))
    return schedule, grades


def half_loaded(games=12, game="g05"):
    """One game graded on ONE SIDE ONLY, which inspect_games rejects.

    Different from an ungraded game and the only shape that tests the
    filter: the rows exist, so dropping the filter would let them into a
    player's own average as evidence from a game the pilot rejected.
    """
    schedule, grades = two_club_season(games=games, ungraded={game})
    grades.extend(dict(
        game_id=game, player_id=f"h{slot}", team_id="h", home=True,
        played=True, seconds_played=2880, o_net_pts=0, d_net_pts=0,
        o_team_poss=90, d_team_poss=90) for slot in range(5))
    return schedule, grades


def participation_logs(schedule, ungraded):
    """Who played the ungraded games, as our own box scores would say."""
    return [dict(game_id=game, player_id=f"{team}{slot}", team_id=team,
                 min=48.0)
            for game in ungraded for team in ("h", "a")
            for slot in range(5)]


def test_one_ungraded_game_refuses_the_whole_season_by_default():
    """The published behaviour, which is why only four seasons ranked."""
    from src.nba.titles.impact import season_trial

    schedule, grades = two_club_season(ungraded={"g05"})
    ranked, runs, report, review = season_trial(
        2005, schedule, grades, expected=(12, 2),
        official_logs=participation_logs(schedule, {"g05"}))
    assert report["rank_status"] == "insufficient_data"
    assert report["rejected_regular_games"] == 1
    assert ranked == []


def test_the_same_season_is_ranked_and_bounded_when_it_is_allowed():
    from src.nba.titles.impact import season_trial

    schedule, grades = two_club_season(ungraded={"g05"})
    ranked, runs, report, review = season_trial(
        2005, schedule, grades, expected=(12, 2), allow_incomplete=True,
        official_logs=participation_logs(schedule, {"g05"}))
    assert report["rank_status"] == "bounded"
    assert report["rejected_regular_games"] == 1
    # Ten men, and the one with the net points is first.
    assert len(ranked) == 10
    assert ranked[0]["nba_id"] == "h0"
    # Eleven graded games, so eleven appearances each -- the ungraded one
    # is not evidence for anybody.
    assert {row["games"] for row in ranked} == {11}
    # And the cutoff carries a bound, because ten grades are unaccounted.
    assert report["unknown_threshold_games_upper_bound"] == 10
    assert report["elite_grade_lower"] != report["elite_grade_upper"]


def test_a_complete_season_is_unchanged_by_the_flag():
    from src.nba.titles.impact import season_trial

    schedule, grades = two_club_season()
    plain = season_trial(2005, schedule, grades, expected=(12, 2))
    allowed = season_trial(2005, schedule, grades, expected=(12, 2),
                           allow_incomplete=True)
    assert plain[2]["rank_status"] == "evaluated"
    assert allowed[2] == plain[2]
    assert allowed[0] == plain[0]


def test_an_unbounded_shortfall_still_refuses_whatever_the_flag_says():
    """No participation rows for the missing game, so nothing bounds it."""
    from src.nba.titles.impact import season_trial

    schedule, grades = two_club_season(ungraded={"g05"})
    ranked, runs, report, review = season_trial(
        2005, schedule, grades, expected=(12, 2), allow_incomplete=True,
        official_logs=())
    assert report["playoff_status"] == "regular_sample_unbounded"
    assert ranked == []


def test_a_rejected_game_s_own_grades_are_not_evidence_for_anybody():
    """Half-loaded, so the rows exist and must still not count."""
    from src.nba.titles.impact import season_trial

    schedule, grades = half_loaded()
    ranked, runs, report, review = season_trial(
        2005, schedule, grades, expected=(12, 2), allow_incomplete=True,
        official_logs=participation_logs(schedule, {"g05"}))
    assert report["rank_status"] == "bounded"
    assert report["rejected_regular_games"] == 1
    # Eleven for everyone, home side included, even though five home
    # grades exist for the twelfth.
    assert {row["games"] for row in ranked} == {11}


# --- how precisely the appearances were recorded -------------------------

def club(team, seconds):
    """One club's appearances in one game, at the seconds given."""
    return [dict(game_id="g", player_id=f"{team}{slot}", team_id=team,
                 home=(team == "h"), played=True, seconds_played=value,
                 o_net_pts=0, d_net_pts=0, o_team_poss=90, d_team_poss=90)
            for slot, value in enumerate(seconds)]


def one_game(home_seconds, away_seconds):
    from src.nba.titles.impact import inspect_games

    schedule = [dict(game_id="g", game_type="regular_season",
                     home_team_id="h", away_team_id="a")]
    grades = club("h", home_seconds) + club("a", away_seconds)
    return inspect_games(schedule, grades)[2]


def test_exact_seconds_keep_the_thirty_second_tolerance():
    """ESPN's own seconds are not multiples of sixty, so nothing changes."""
    exact = [2881, 2879, 2880, 2880, 2880]      # 14,400 on the nose
    assert one_game(exact, exact) == {}
    # Forty seconds out, with one appearance not a whole minute, is still
    # a game whose floor time does not add up.
    assert one_game([2881, 2879, 2880, 2880, 2840], exact) == {
        "g": "team_minutes_disagree"}


def test_whole_minute_appearances_get_half_a_minute_a_man():
    """2005-06 on, `person_game.minutes` is whole minutes.

    Eleven men rounded to the minute add to 240 give or take a couple,
    and at thirty seconds that rejected 985 of 1,218 games in 2005-06.
    """
    # Eleven whole-minute appearances two minutes short of 240.
    short = [32 * 60, 30 * 60, 28 * 60, 26 * 60, 24 * 60, 22 * 60,
             20 * 60, 18 * 60, 16 * 60, 14 * 60, 8 * 60]
    assert sum(short) == 238 * 60
    exact = [2880] * 5
    assert one_game(short, exact) == {}
    # Half a minute a man is 5.5 minutes for eleven; seven minutes out is
    # still rejected, because a missing man is minutes and not seconds.
    too_short = short[:-1] + [1 * 60]
    assert sum(too_short) == 231 * 60
    assert one_game(too_short, exact) == {"g": "team_minutes_disagree"}


def test_a_missing_starter_is_still_caught_at_either_precision():
    from src.nba.titles.impact import minute_slack

    whole = [dict(seconds_played=30 * 60) for _ in range(11)]
    # Eleven men buy 5.5 minutes of slack. A starter is thirty.
    assert minute_slack(whole) == 330
    assert minute_slack([dict(seconds_played=1801)]) == 30
    assert minute_slack([]) == 30
    # A zero-second cameo is a whole number of minutes, not an exception.
    assert minute_slack([dict(seconds_played=0)]) == 30


def test_one_club_recorded_exactly_does_not_lend_the_other_its_slack():
    """The tolerance is per club, because the precision is per club."""
    whole_short = [32 * 60, 30 * 60, 28 * 60, 26 * 60, 24 * 60, 22 * 60,
                   20 * 60, 18 * 60, 16 * 60, 14 * 60, 8 * 60]
    # The away club is exact AND two minutes short, which is a real
    # disagreement however precise the home club's rows are.
    exact_short = [2881, 2879, 2880, 2880, 2880 - 120]
    assert one_game(whole_short, exact_short) == {
        "g": "team_minutes_disagree"}


def test_an_exact_club_does_not_take_the_whole_minute_club_s_slack_away():
    """The other half of per-club: pooling the rows would REJECT a good game.

    The home club is recorded in whole minutes and two minutes short of
    240, which half a minute a man covers. The away club carries ESPN's
    own seconds, which are not multiples of sixty. Read per club the game
    is fine; read over both clubs' rows at once the tolerance collapses to
    thirty seconds and a sound game is thrown away -- which is how 985 of
    1,218 games in 2005-06 were lost.
    """
    whole_short = [32 * 60, 30 * 60, 28 * 60, 26 * 60, 24 * 60, 22 * 60,
                   20 * 60, 18 * 60, 16 * 60, 14 * 60, 8 * 60]
    assert sum(whole_short) == 238 * 60
    exact_full = [2881, 2879, 2880, 2880, 2880]
    assert sum(exact_full) == 14400
    assert any(value % 60 for value in exact_full)
    assert one_game(whole_short, exact_full) == {}
