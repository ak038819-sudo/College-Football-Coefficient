"""Measured Net Points pilot for NBA impact norms. Research only."""

from collections import Counter, defaultdict
from fractions import Fraction
from math import ceil

from src.nba import net_points

from .definitions import NORMS
from .evaluation import QUALIFIED, _counts, decision

MODEL = "espn-net-points-season-reset-pilot-v1"


def competitive_ranks(scores):
    ranks, previous, rank = {}, None, 0
    for position, (player, score) in enumerate(sorted(scores.items(), key=lambda item: -item[1]), 1):
        if score != previous:
            rank = position
        ranks[player], previous = rank, score
    return ranks


def aggregate_games(rows):
    def rate(net, possessions):
        points = sum(Fraction(str(row[net])) for row in rows)
        exposure = sum(Fraction(str(row[possessions])) for row in rows)
        return 100 * points / exposure

    return rate("o_net_pts", "o_team_poss"), rate("d_net_pts", "d_team_poss")


def usable(row):
    return net_points.gradeable({
        "played": row["played"], "offense_net_points": row["o_net_pts"],
        "defense_net_points": row["d_net_pts"], "offense_team_possessions": row["o_team_poss"],
        "defense_team_possessions": row["d_team_poss"],
    })


# A club's floor time is five men for forty-eight minutes, plus five for
# each five-minute overtime. How far from that it may sit depends on how
# precisely the appearances were recorded.
FULL_GAME_SECONDS = 14400
OVERTIME_SECONDS = 1500
EXACT_SLACK = 30


def minute_slack(rows):
    """How far a club's floor time may sit from a full game's.

    Thirty seconds where the appearances are exact. WHERE EVERY ONE IS A
    WHOLE NUMBER OF MINUTES, half a minute a man, because that is the
    most each can be out by and the errors do not have to cancel.

    This is not a loosening of the guard, it is the guard reading its own
    input. `person_game.minutes` is whole minutes from 2005-06 on, so the
    estimated grades carry whole-minute appearances and a club of eleven
    men adds to 240 give or take a couple. At thirty seconds that
    REJECTED EIGHTY PER CENT OF EVERY ESTIMATED SEASON -- 985 of 1,218
    games in 2005-06, 772 of 990 in 2011-12, 950 to 996 a season from
    2005-06 to 2017-18 -- for a rounding artefact and not a missing
    player. Only four of twenty-six seasons published a ranking because
    of it. The measured tier carries ESPN's own seconds, which are not
    multiples of sixty, so it keeps the exact tolerance; and a missing
    starter is thirty minutes, far outside either.
    """
    if not rows:
        return EXACT_SLACK
    if any((row["seconds_played"] or 0) % 60 for row in rows):
        return EXACT_SLACK
    return EXACT_SLACK * len(rows)


def inspect_games(schedule, grades):
    games = {row["game_id"]: row for row in schedule
             if row["game_type"] in {"regular_season", "playoffs"}}
    if len(games) != sum(row["game_type"] in {"regular_season", "playoffs"} for row in schedule):
        raise ValueError("Duplicate scheduled game ID")
    per_game = defaultdict(list)
    seen, duplicate_games = set(), set()
    for row in grades:
        game, player = row["game_id"], row["player_id"]
        if game in games and row["played"]:
            if (game, player) in seen:
                duplicate_games.add(game)
            seen.add((game, player))
            per_game[game].append(row)
    rejected, repaired = {}, set()
    for game, entry in games.items():
        expected = {entry["home_team_id"], entry["away_team_id"]}
        players = per_game[game]
        seconds = Counter()
        for row in players:
            seconds[row["team_id"]] += row["seconds_played"] or 0
        if None in expected:
            home = {row["team_id"] for row in players if row["home"] is True}
            away = {row["team_id"] for row in players if row["home"] is False}
            if len(home) == len(away) == 1 and len(home | away) == 2:
                entry = dict(entry, home_team_id=next(iter(home)), away_team_id=next(iter(away)))
                games[game] = entry
                expected = home | away
                repaired.add(game)
        if game in duplicate_games:
            reason = "duplicate_player"
        elif None in expected or len(expected) != 2 or seconds.keys() != expected:
            reason = "missing_or_unexpected_team"
        elif any(not row["player_id"] or row["seconds_played"] is None
                 or row["seconds_played"] < 0
                 or (row["seconds_played"] > 60 and not usable(row)) for row in players):
            reason = "unusable_appearance"
        else:
            # Five players times 48 minutes, plus five times each five-minute
            # overtime period, and `minute_slack` for how precisely the
            # appearances were recorded.
            target = (FULL_GAME_SECONDS + OVERTIME_SECONDS
                      * max(0, round((max(seconds.values()) - FULL_GAME_SECONDS)
                                     / OVERTIME_SECONDS)))
            reason = None
            for team, total in seconds.items():
                allowed = minute_slack([row for row in players
                                        if row["team_id"] == team])
                if abs(total - target) > allowed:
                    reason = "team_minutes_disagree"
        if reason:
            rejected[game] = reason
    return games, per_game, rejected, repaired


def percentile_bounds(sample, percentile, unknown):
    """Nearest-rank bounds allowing up to unknown arbitrary observations."""
    scores = sorted(sample)
    index = ceil(Fraction(percentile, 100) * (len(scores) + unknown))
    low_index = index - unknown
    lower = scores[low_index - 1] if low_index > 0 else None
    upper = scores[index - 1] if index <= len(scores) else None
    return lower, upper


def missing_sample_bound(game_ids, games, logs):
    """Use the official participation rows as a ceiling on missing grades."""
    by_game = defaultdict(list)
    for row in logs:
        if row["game_id"] in game_ids and row["min"] and row["min"] > 0:
            by_game[row["game_id"]].append(row)
    for key in game_ids:
        expected = {games[key]["away_team_id"], games[key]["home_team_id"]}
        players = by_game[key]
        minutes = Counter()
        for row in players:
            minutes[row["team_id"]] += round(row["min"] * 60)
        if (None in expected or minutes.keys() != expected or len(expected) != 2
                or len({row["player_id"] for row in players}) != len(players)):
            return None
        match_seconds = 14400 + 1500 * max(0, round((max(minutes.values()) - 14400) / 1500))
        if any(abs(value - match_seconds) > 90 for value in minutes.values()):
            return None
    return sum(len(rows) for rows in by_game.values())


def campaign_status(guaranteed, possible, required):
    if guaranteed >= required:
        return "qualified"
    if possible < required:
        return "below_threshold"
    return "insufficient_data"


# The regular-season games ESPN's own archive carries, season by season.
# A PARTIAL SCHEDULE IS NOT A SEASON: a league-wide ranking taken from
# half a season's grades ranks nobody, and the symptom would be a board
# rather than an error. These are the ARCHIVE's counts and not the
# league's -- it carries 1,059 for 2019-20, where the league played
# 1,059 of a scheduled 1,230 before the season was cut short -- so they
# belong to the Parquet source and are not a fact about the NBA.
ESPN_FULL_SCHEDULE = {2019: 1230, 2020: 1059, 2021: 1080, 2022: 1230,
                      2023: 1230, 2024: 1230, 2025: 1230, 2026: 1230}
ESPN_CLUBS = 30


def season_trial(season, schedule, grades, *, participation=Fraction(7, 10), minutes=24,
                 elite_percentile=90, playoff_minimum=10, official_logs=None,
                 expected=None, allow_incomplete=False):
    """One season's ranking and playoff runs.

    `allow_incomplete` lets a season whose grades do not cover every game
    be RANKED ANYWAY, from the games that are graded, with the uncertainty
    stated rather than the season thrown away. It DEFAULTS TO FALSE, so
    the Parquet path and every committed result are unchanged.

    It is only honest where the shortfall is bounded: a rejected game's
    grades are bounded by `official_logs` through
    `missing_sample_bound`, and where that returns None this function
    still refuses, whatever the flag says. What the flag buys is a
    ranking plus `elite_grade_lower`/`elite_grade_upper`, which say how
    far the cutoff could move if every missing grade went the worst way.
    A reader can then judge the ranking instead of being handed nothing.

    `expected` is `(regular games, clubs)` and overrides the archive's own
    table above. The DATABASE source passes the season's own counts,
    measured from the `game` table in the same run, because the league had
    29 clubs until 2004-05 and played 990 games in the 2011-12 lockout --
    numbers a table written down in code would have to be right about, and
    which the archive it was written for does not reach anyway. Left out,
    the Parquet path behaves exactly as it did, so every committed result
    is still reproducible.
    """
    games, rows, rejected, repaired = inspect_games(schedule, grades)
    regular = [game for game, row in games.items() if row["game_type"] == "regular_season"]
    playoffs = [game for game, row in games.items() if row["game_type"] == "playoffs"]
    teams = Counter(team for game in regular for team in
                    (games[game]["away_team_id"], games[game]["home_team_id"]))
    want_games, want_clubs = (expected if expected is not None
                              else (ESPN_FULL_SCHEDULE.get(season),
                                    ESPN_CLUBS))
    if len(regular) != want_games or len(teams) != want_clubs:
        raise ValueError(
            f"{season} is not a full NBA pilot schedule: {len(regular)} "
            f"graded regular games of {want_games} and {len(teams)} clubs "
            f"of {want_clubs}")
    appearance_rows = defaultdict(list)
    for game in regular:
        if game in rejected:
            # A REJECTED GAME IS NOT EVIDENCE. With a complete season
            # there are none, so this changes nothing there; under
            # `allow_incomplete` it is what keeps an ungraded game from
            # entering a player's own average as a game he did not play.
            continue
        for row in rows[game]:
            appearance_rows[row["player_id"]].append(row)
    review = [
        dict(season=season, game_id=game, stage=games[game]["game_type"], problem=reason)
        for game, reason in sorted(rejected.items())
    ] + [
        dict(season=season, game_id=game, stage=games[game]["game_type"], problem="teams_from_grade_home_away")
        for game in sorted(repaired)
    ]
    valid_regular = not (set(regular) & rejected.keys())
    rankable = valid_regular or allow_incomplete
    report = dict(season=season, regular_games=len(regular), playoff_games=len(playoffs),
                  rejected_regular_games=sum(game in rejected for game in regular),
                  rejected_playoff_games=sum(game in rejected for game in playoffs),
                  inferred_team_games=len(repaired),
                  omitted_short_regular_grades=sum(not usable(row) for game in regular for row in rows[game]
                                                   if row["seconds_played"] is not None
                                                   and 0 <= row["seconds_played"] <= 60),
                  rank_status=("evaluated" if valid_regular
                               else "bounded" if allow_incomplete
                               else "insufficient_data"))
    bad_regular = set(regular) & rejected.keys()
    unknown_sample = 0
    if bad_regular:
        unknown_sample = missing_sample_bound(bad_regular, games, official_logs or ())
        if unknown_sample is None:
            report["playoff_status"] = "regular_sample_unbounded"
            return [], [], report, review

    scores, sample = {}, []
    for player, appearances in (appearance_rows.items() if rankable else ()):
        schedule_length = max(teams[row["team_id"]] for row in appearances)
        minutes_played = sum(row["seconds_played"] for row in appearances)
        if (len(appearances) < participation * schedule_length
                or minutes_played < 60 * minutes * len(appearances)):
            continue
        offense, defense = aggregate_games([row for row in appearances if usable(row)])
        scores[player] = (offense + defense, offense, defense, len(appearances), minutes_played)
    for appearances in appearance_rows.values():
        for row in appearances:
            if row["game_id"] not in bad_regular and row["seconds_played"] >= 60 * minutes:
                sample.append(sum(aggregate_games([row])))
    if (rankable and not scores) or not sample:
        raise ValueError(f"{season} has no eligible impact sample")
    ranks = [competitive_ranks({player: row[index] for player, row in scores.items()})
             for index in range(3)]
    ranked = [
        dict(season=season, nba_id=player, overall_rank=ranks[0][player],
             offense_rank=ranks[1][player], defense_rank=ranks[2][player],
             net_per_100=round(float(row[0]), 6), offense_per_100=round(float(row[1]), 6),
             defense_per_100=round(float(row[2]), 6), games=row[3], minutes=round(row[4] / 60, 2))
        for player, row in sorted(scores.items(), key=lambda item: (ranks[0][item[0]], item[0]))
    ]
    lower, upper = percentile_bounds(sample, elite_percentile, unknown_sample)
    report.update(eligible_players=len(scores), threshold_games=len(sample),
                  unknown_threshold_games_upper_bound=unknown_sample,
                  elite_grade_cutoff=round(float(lower), 6) if lower == upper and lower is not None else None,
                  elite_grade_lower=round(float(lower), 6) if lower is not None else None,
                  elite_grade_upper=round(float(upper), 6) if upper is not None else None,
                  playoff_status="bounded" if unknown_sample else "evaluated")

    runs = []
    team_games, team_players = defaultdict(set), defaultdict(set)
    guaranteed_elite, possible_elite = Counter(), Counter()
    for game in playoffs:
        scheduled_teams = {games[game]["home_team_id"], games[game]["away_team_id"]}
        if None in scheduled_teams:
            # With no known opponent the affected playoff runs cannot be bounded.
            report["playoff_status"] = "schedule_unresolved"
            return ranked, [], report, review
        for team in scheduled_teams:
            team_games[team].add(game)
        for row in rows[game]:
            team, player = row["team_id"], row["player_id"]
            if team not in scheduled_teams or not player:
                continue
            team_players[team].add(player)
            if game not in rejected and row["seconds_played"] >= 60 * minutes:
                grade = sum(aggregate_games([row]))
                if upper is not None and grade >= upper:
                    guaranteed_elite[team, player] += 1
                if lower is None or grade >= lower:
                    possible_elite[team, player] += 1
    for team, games_played in sorted(team_games.items()):
        if len(games_played) < playoff_minimum:
            continue
        missing = len(games_played & rejected.keys())
        required = ceil(Fraction(865, 1000) * len(games_played))
        for player in sorted(team_players[team]):
            elite = guaranteed_elite[team, player]
            possible = possible_elite[team, player] + missing
            status = campaign_status(elite, possible, required)
            runs.append(dict(season=season, nba_id=player, team_id=team, team_games=len(games_played),
                             elite_games=elite, possible_elite_games=possible, required=required, unresolved_games=missing, status=status))
    return ranked, runs, report, review


def qualifying_impact_paths(rankings):
    """Return positively observed impact pathways and their first observed year."""
    by_threshold = {
        ("ASC", "first"): ({r["season"] for r in rankings if r["overall_rank"] == 1}, 3),
        ("ASC", "top_three"): ({r["season"] for r in rankings if r["overall_rank"] <= 3}, 7),
        ("STD", "top_ten"): ({r["season"] for r in rankings if r["overall_rank"] <= 10}, 7),
        ("BAS", "top_five_impact"): ({r["season"] for r in rankings if r["defense_rank"] <= 5}, 6),
        ("CMP", "simultaneous_top_ten"): ({
            r["season"] for r in rankings if r["offense_rank"] <= 10 and r["defense_rank"] <= 10
        }, 5),
    }
    outcomes = []
    for (code, path), (winning, count) in by_threshold.items():
        result = decision((winning,), (winning,), NORMS[code][2][path], _counts(count))
        if result.status == QUALIFIED:
            outcomes.append((code, path, result.earned_season, result.observed))
    top = by_threshold["ASC", "top_three"][0]
    for start in sorted(top):
        if set(range(start, start + 5)) <= top:
            outcomes.append(("ASC", "consecutive_top_three", start + 4, tuple(range(start, start + 5))))
            break
    return outcomes


def season_totals_trial(season, schedule, logs, totals, *, participation, minutes):
    """Rank official season totals after NBA game logs establish the complete cohort."""
    scheduled = {row["game_id"]: row for row in schedule if row["game_type"] == "regular_season"}
    sides, appearances = defaultdict(set), defaultdict(list)
    seen = set()
    for row in logs:
        game, player = row["game_id"], row["player_id"]
        if game not in scheduled or not row["min"] or row["min"] <= 0:
            continue
        if (game, player) in seen:
            raise ValueError(f"{season}: duplicate official appearance {game}/{player}")
        seen.add((game, player))
        sides[game].add(row["team_id"])
        appearances[player].append(row)
    team_games = Counter()
    for game, entry in scheduled.items():
        expected = {entry["home_team_id"], entry["away_team_id"]}
        observed = sides[game]
        if len(observed) != 2 or not (expected - {None}) <= observed:
            raise ValueError(f"{season}: unverified NBA game-log coverage for {game}")
        team_games.update(observed)
    if len(team_games) != 30:
        raise ValueError(f"{season}: incomplete NBA team population")

    aggregate = {}
    for row in totals:
        if row["season_type"] != "regular_season":
            continue
        key = row["player_id"]
        if key in aggregate:
            raise ValueError(f"{season}: duplicate regular-season total for {key}")
        aggregate[key] = row
    eligible, unresolved = {}, []
    differences = []
    for key, games in sorted(appearances.items()):
        duration = sum(round(row["min"] * 60) for row in games)
        denominator = max(team_games[row["team_id"]] for row in games)
        if len(games) < participation * denominator or duration < minutes * 60 * len(games):
            continue
        total = aggregate.get(key)
        if total is None or total["gp"] != len(games) or not usable(dict(total, played=True)):
            unresolved.append(key)
            continue
        offense, defense = aggregate_games([total])
        eligible[key] = (offense + defense, offense, defense, len(games), duration)
        if total["min"] is not None:
            differences.append(abs(total["min"] - duration / 60))
    # A player the game logs omit ENTIRELY never reaches `appearances`, so
    # none of the checks above can see him: both his clubs still played
    # every scheduled game, and the totals are only read for players the
    # logs already named. His own season total can see him, and a missing
    # competitor moves everyone below him up a place -- which is the whole
    # quantity these rankings are read for. So a regular-season total that
    # would clear the eligibility bar with no appearance behind it leaves
    # the season unresolved rather than ranked. The bar is taken against
    # the SHORTEST team schedule, because the totals do not say whose club
    # he played for, and the inclusive reading is the safe one here.
    shortest = min(team_games.values())
    omitted = []
    for key, total in sorted(aggregate.items()):
        if key in appearances or total["gp"] is None or total["gp"] < 1:
            continue
        if total["gp"] < participation * shortest:
            continue
        if total["min"] is not None and total["min"] < minutes * total["gp"]:
            continue
        omitted.append(key)
    unresolved.extend(omitted)
    if not eligible and not unresolved:
        raise ValueError(f"{season}: no players eligible for a season-total ranking")
    audit = dict(source="espn_season_totals_nba_game_logs", eligible_players=len(eligible) + len(unresolved),
                 unresolved_eligible_players=len(unresolved), unresolved_nba_ids=";".join(unresolved),
                 players_absent_from_game_logs=len(omitted),
                 largest_minutes_difference=round(max(differences), 3) if differences else None)
    if unresolved:
        return [], audit
    ranks = [competitive_ranks({player: row[index] for player, row in eligible.items()})
             for index in range(3)]
    return [
        dict(season=season, nba_id=player, overall_rank=ranks[0][player], offense_rank=ranks[1][player],
             defense_rank=ranks[2][player], net_per_100=round(float(row[0]), 6),
             offense_per_100=round(float(row[1]), 6), defense_per_100=round(float(row[2]), 6),
             games=row[3], minutes=round(row[4] / 60, 2), source=audit["source"])
        for player, row in sorted(eligible.items(), key=lambda item: (ranks[0][item[0]], item[0]))
    ], audit
