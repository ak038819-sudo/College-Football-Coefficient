"""The real playoff bracket: the one the Bracket view draws.

Two kinds of test here, and both are needed.

The ones on a HAND-BUILT bracket pin the seed arithmetic to literals -- a real
season cannot do that, because every number it would check comes out of the
same code being checked. The ones on the REAL DATABASE are the ones that would
have caught the bug this layer exists to prevent: a bracket that disagrees with
the playoff that was actually played. 2024 is the sharp case -- the CFP still
gave the top four seeds to the top four champions that year, so Boise State was
the 3 seed from ninth in the ranking, and any seeding read straight off the
final poll gets eight of the twelve wrong.
"""
import sqlite3

import pytest

from conftest import PLAYOFF_YEARS
from real_cfp_bracket import (
    ROUND_LABELS, build, classify_rounds, final_ranking, round_of, verify_seeds,
    _seed_twelve,
)
from select_cfp_field import FIELD_SIZE, FIRST_ROUND_PAIRS, QUARTERFINALS

# The seeded 12-team bracket, as the real one is shaped. Only the fields the
# seeding reads are filled in; `build` is tested against the database below.
BYES = {1: "Alpha", 2: "Bravo", 3: "Charlie", 4: "Delta"}
HOSTS = {5: "Echo", 6: "Foxtrot", 7: "Golf", 8: "Hotel"}
VISITORS = {12: "India", 11: "Juliett", 10: "Kilo", 9: "Lima"}
# A final ranking that is NOT the seeding: the three champions below the at-large
# teams are exactly the 2024 situation this module was written for.
RANKING = {"Alpha": 1, "Bravo": 2, "Echo": 3, "Foxtrot": 4, "Golf": 5, "Hotel": 6,
           "Lima": 7, "Kilo": 8, "Charlie": 9, "Juliett": 10, "India": 11, "Delta": 14}


def _game(home, away, **extra):
    game = {"home": home, "away": away, "home_score": None, "away_score": None,
            "winner": None, "completed": False, "neutral_site": True,
            "notes": "", "round": None, "date": "2026-12-20", "venue": ""}
    game.update(extra)
    return game


def _bracket():
    first = [_game(HOSTS[high], VISITORS[low], neutral_site=False,
                   winner=HOSTS[high], completed=True)
             for high, low in FIRST_ROUND_PAIRS]
    quarters = [_game(BYES[bye], HOSTS[pair[0]]) for bye, pair in QUARTERFINALS]
    return {"first_round": first, "quarterfinal": quarters}


def test_rounds_are_read_off_the_providers_own_note():
    assert round_of("College Football Playoff First Round Game") == "first_round"
    assert round_of("College Football Playoff Quarterfinal at the Vrbo Fiesta Bowl") \
        == "quarterfinal"
    assert round_of("ALLSTATE SUGAR BOWL - SEMIFINAL") == "semifinal"
    assert round_of("CFP NATIONAL CHAMPIONSHIP GAME PRES. BY AT&T") == "championship"
    # A bowl that is not a playoff game names no round, and neither does a
    # missing note -- 2016's two semifinals carry none at all.
    assert round_of("Allstate Sugar Bowl") is None
    assert round_of(None) is None
    assert set(ROUND_LABELS) == {"first_round", "quarterfinal", "semifinal", "championship"}


def test_a_four_team_season_with_no_notes_is_still_a_bracket():
    games = [_game("Alpha", "Delta", date="2016-12-31"),
             _game("Bravo", "Charlie", date="2017-01-01"),
             _game("Alpha", "Bravo", date="2017-01-10")]
    classify_rounds(games)
    assert [g["round"] for g in games] == ["semifinal", "semifinal", "championship"]


def test_an_unlabelled_game_in_a_twelve_team_season_is_not_guessed():
    """Only the three-game shape is unambiguous; anything else stays unknown."""
    games = [_game("Echo", "India", round="first_round") for _ in range(4)]
    games.append(_game("Alpha", "Echo"))
    classify_rounds(games)
    assert games[-1]["round"] is None


def test_the_seeds_come_from_the_shape_not_from_the_ranking():
    seeds, problems = _seed_twelve(_bracket(), RANKING)
    assert problems == []
    assert seeds == {"Alpha": 1, "Bravo": 2, "Charlie": 3, "Delta": 4,
                     "Echo": 5, "Foxtrot": 6, "Golf": 7, "Hotel": 8,
                     "Lima": 9, "Kilo": 10, "Juliett": 11, "India": 12}
    # Spelled out rather than compared to the constants the code itself reads:
    # Charlie is ninth in the ranking and the 3 seed, Delta fourteenth and the 4.
    assert (RANKING["Charlie"], seeds["Charlie"]) == (9, 3)
    assert (RANKING["Delta"], seeds["Delta"]) == (14, 4)
    assert verify_seeds(_bracket(), seeds, FIELD_SIZE, RANKING) == []


def test_a_bracket_the_format_does_not_explain_loses_its_seeds():
    bad = _bracket()
    # The 5 seed's host and the 8 seed's host swap visitors, which no pairing in
    # the format produces.
    bad["first_round"][0]["away"], bad["first_round"][3]["away"] = \
        bad["first_round"][3]["away"], bad["first_round"][0]["away"]
    seeds, problems = _seed_twelve(bad, RANKING)
    assert verify_seeds(bad, seeds, FIELD_SIZE, RANKING) or problems, \
        "a bracket that contradicts the format was accepted"
    # Lima is seventh in the ranking and would be holding the 12 seed, below
    # three teams the committee ranked under it.
    assert seeds["Lima"] == 12 and RANKING["Lima"] == 7


def test_a_host_that_the_ranking_does_not_hold_is_reported():
    ranking = {k: v for k, v in RANKING.items() if k != "Golf"}
    _, problems = _seed_twelve(_bracket(), ranking)
    assert any("Golf" in p for p in problems)


# ---------------------------------------------------------------------------
# The real archive.

REAL_2024 = {
    "Oregon": 1, "Georgia": 2, "Boise State": 3, "Arizona State": 4, "Texas": 5,
    "Penn State": 6, "Notre Dame": 7, "Ohio State": 8, "Tennessee": 9,
    "Indiana": 10, "SMU": 11, "Clemson": 12,
}
REAL_2024_FIRST_ROUND = {
    ("Texas", "Clemson", 38, 24), ("Penn State", "SMU", 38, 10),
    ("Notre Dame", "Indiana", 27, 17), ("Ohio State", "Tennessee", 42, 17),
}


def test_the_database_holds_the_committee_rankings(db_conn):
    """Without them no bracket can be seeded, and every seeding test fails.

    The CI bootstrap built its database without `data/raw/rankings_*.csv` until
    this layer needed it, so this says so in one line rather than through
    thirteen seasons each reporting four unranked hosts.
    """
    assert final_ranking(db_conn, 2024), \
        "poll_rankings is empty -- load data/raw/rankings_*.csv with src/load_rankings.py"


def test_the_2024_bracket_is_the_one_that_was_played(db_conn):
    """Literal teams, literal seeds, literal scores -- the published bracket."""
    bracket = build(db_conn, 2024)
    assert bracket is not None
    assert bracket["seeding"] == "verified", bracket["seed_notes"]
    assert {q["team"]: q["seed"] for q in bracket["seeds"]} == REAL_2024
    rounds = {r["round"]: r for r in bracket["rounds"]}
    assert {(g["home"], g["away"], g["home_score"], g["away_score"])
            for g in rounds["first_round"]["games"]} == REAL_2024_FIRST_ROUND
    assert len(rounds["quarterfinal"]["games"]) == 4
    assert len(rounds["semifinal"]["games"]) == 2
    assert bracket["champion"] == "Ohio State"
    assert bracket["games_played"] == bracket["games_total"] == 11


def test_the_2024_seeding_is_not_the_final_rankings_order(db_conn):
    """The test that fails if the seeds are ever read straight off the poll."""
    bracket = build(db_conn, 2024)
    seeds = {q["team"]: q["seed"] for q in bracket["seeds"]}
    ranking = final_ranking(db_conn, 2024)
    by_poll = sorted(seeds, key=lambda t: ranking.get(t, 99))
    poll_seeds = {team: i + 1 for i, team in enumerate(by_poll)}
    assert poll_seeds != seeds
    assert seeds["Boise State"] == 3 and ranking["Boise State"] == 9


@pytest.mark.parametrize("year", PLAYOFF_YEARS)
def test_every_season_the_archive_covers_builds_a_consistent_bracket(db_conn, year):
    bracket = build(db_conn, year)
    if bracket is None:
        pytest.skip(f"{year} has no playoff games in the archive")
    assert bracket["seeding"] == "verified", bracket["seed_notes"]
    seeds = {q["team"]: q["seed"] for q in bracket["seeds"]}
    assert sorted(seeds.values()) == list(range(1, bracket["field_size"] + 1))
    for rnd in bracket["rounds"]:
        assert len(rnd["games"]) <= rnd["expected"] or rnd["round"] == "other"
    for rnd in bracket["rounds"]:
        for game in rnd["games"]:
            if game["completed"]:
                assert game["winner"] in (game["home"], game["away"])
                assert game["home_score"] is not None and game["away_score"] is not None
            else:
                assert game["winner"] is None


def test_the_bracket_holds_every_playoff_game_the_archive_has_scheduled(db_conn):
    """A bracket must not stop at the last completed round.

    Games move from `scheduled_games` to `games` only once they are final, so a
    bracket read from `games` alone silently loses every round still to come --
    which for a season in progress is most of the bracket. Counted against both
    tables, so dropping the second one fails here instead of quietly reporting
    a shorter playoff as a complete one.
    """
    season = db_conn.execute(
        "SELECT MAX(season_year) FROM scheduled_games WHERE game_phase = 'cfp'").fetchone()[0]
    if season is None:
        pytest.skip("no playoff game is scheduled in this archive")
    scheduled = db_conn.execute(
        "SELECT COUNT(*) FROM scheduled_games WHERE game_phase = 'cfp' AND season_year = ?",
        (season,)).fetchone()[0]
    played = db_conn.execute(
        "SELECT COUNT(*) FROM games WHERE game_phase = 'cfp' AND season_year = ?",
        (season,)).fetchone()[0]
    bracket = build(db_conn, season)
    assert bracket is not None
    assert bracket["games_total"] == played + scheduled
    unplayed = [g for r in bracket["rounds"] for g in r["games"] if not g["completed"]]
    assert len(unplayed) == scheduled
    assert all(g["home"] and g["away"] for g in unplayed)


def test_a_season_before_the_playoff_has_no_bracket(db_conn):
    assert build(db_conn, 2008) is None


def test_the_bracket_is_the_providers_games_and_not_the_models_field(db_conn):
    """Every game reported here is a row of the archive with phase 'cfp'."""
    bracket = build(db_conn, 2024)
    ids = {g["game_id"] for r in bracket["rounds"] for g in r["games"]}
    stored = {row[0] for row in db_conn.execute(
        "SELECT game_id FROM games WHERE season_year = 2024 AND game_phase = 'cfp'")}
    assert ids == stored


def test_reading_the_bracket_cannot_write_to_the_database(db_path):
    """The Bracket view's source is read-only, proved by exercising a write."""
    conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
    try:
        assert build(conn, 2024) is not None
        with pytest.raises(sqlite3.OperationalError):
            conn.execute("UPDATE games SET home_score = home_score WHERE game_id = -1")
    finally:
        conn.close()
