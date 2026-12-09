import hashlib
import json
import sqlite3

import pytest

from scripts.backtest_nba_gm import run
from src.nba import store
from src.nba.titles import evaluation as ev
from src.nba.titles.certification import certify, replace_norm, revoke_norm
from src.nba.titles.definitions import NORMS, VERSION
from src.nba.titles.research import open_ledger

PERSON = "nba:espn:player:1"
CAREER = set(range(2000, 2012))
COVERED = {award: CAREER for award in ev.AWARD_START}


def awards(name, years):
    return [dict(award=name, season=year) for year in years]


@pytest.mark.parametrize(("norm", "path", "award", "count"), [
    ("SOV", "two_mvp", ev.MVP, 2),
    ("BAS", "two_dpoy", ev.DPOY, 2),
    ("BAS", "five_first_defense", ev.DEFENSE_FIRST, 5),
    ("CNS", "ten", "All-NBA Third Team", 10),
])
def test_distinct_season_award_boundaries(norm, path, award, count):
    rows = awards(award, range(2000, 2000 + count - 1))
    rows += rows[:1]
    assert ev.award_pathways(rows, CAREER, COVERED)[norm, path].status == ev.NOT_QUALIFIED
    rows += awards(award, [2000 + count - 1])
    answer = ev.award_pathways(rows, CAREER, COVERED)[norm, path]
    assert (answer.status, answer.earned_season) == (ev.QUALIFIED, 2000 + count - 1)


def test_voting_pathways_and_winner_exclusion():
    rows = awards(ev.MVP, [2000])
    vote = dict.fromkeys(CAREER)
    vote.update({2000: 1, 2001: 5, 2002: 3})
    result = ev.award_pathways(rows, CAREER, COVERED, voting=vote)
    assert result["SOV", "mvp_and_top_five"].status == ev.NOT_QUALIFIED
    vote.update({2004: 2, 2005: 3, 2008: 2})
    result = ev.award_pathways(rows, CAREER, COVERED, voting=vote)
    assert result["SOV", "mvp_and_top_five"].earned_season == 2004
    assert result["SOV", "top_three"].earned_season == 2008
    assert ev.award_pathways(rows, CAREER, COVERED)["SOV", "top_three"].status == ev.INSUFFICIENT_DATA


def test_consensus_paths_are_independent_and_use_same_window():
    rows = awards(ev.ALL_NBA_FIRST, [2000, 2001, 2002, 2009])
    rows += awards("All-NBA Second Team", [2003, 2004, 2005, 2008, 2009])
    decisions = ev.award_pathways(rows, CAREER, COVERED)
    assert decisions["CNS", "eight_and_four"].earned_season == 2009
    assert decisions["CNS", "six_consecutive"].earned_season == 2005
    assert decisions["CNS", "ten"].status == ev.NOT_QUALIFIED
    rows = [r for r in rows if r["season"] != 2003]
    assert ev.award_pathways(rows, CAREER, COVERED)["CNS", "six_consecutive"].status == ev.NOT_QUALIFIED
    incomplete = {award: seasons - {2003} for award, seasons in COVERED.items()}
    assert ev.award_pathways(rows, CAREER, incomplete)["CNS", "six_consecutive"].status == ev.INSUFFICIENT_DATA


def test_unavailable_defensive_model_remains_unresolved():
    paths = ev.evaluate_player([], set(range(1957, 1967)), {})
    bastion = {path: result for (code, path), result in paths.items() if code == "BAS"}
    assert bastion["two_dpoy"].status == ev.NOT_QUALIFIED
    assert bastion["five_first_defense"].status == ev.NOT_QUALIFIED
    assert ev.aggregate(bastion)[0] == ev.INSUFFICIENT_DATA


def make_db(path=":memory:"):
    db = store.connect(path)
    with db:
        db.execute("INSERT INTO person (person_key, athlete_id, full_name) VALUES (?, 1, 'Test Player')",
                   (PERSON,))
    return db


def test_schema_9_migrates_7_and_defaults_to_no_certification(tmp_path):
    # FROM 7, which is two steps back: 8 is main's season-level impact
    # grades and 9 is this layer. Migrating the older of the two is the
    # case worth driving, because a database that has not been opened
    # since before either layer existed is the one a migration can lose
    # rows from.
    db = make_db(tmp_path / "production.sqlite")
    db.execute("UPDATE schema_version SET version = 7")
    db.commit()
    assert store.migrate(db) == 9
    assert store.migrate(db) == 9
    assert {tuple(row) for row in db.execute("SELECT title_code, required_norm_count FROM title_definitions")} == {
        ("GM", 3)
    }
    assert {row[0] for row in db.execute("SELECT norm_code FROM norm_definitions")} == set(NORMS)
    assert db.execute("SELECT SUM(certification_enabled) FROM norm_definitions").fetchone()[0] == 0
    assert db.execute("SELECT COUNT(*) FROM norm_pathways WHERE approved_model_version IS NOT NULL").fetchone()[0] == 0
    assert db.execute("SELECT COUNT(*) FROM person").fetchone()[0] == 1
    with pytest.raises(ValueError, match="dedicated research"):
        open_ledger(tmp_path / "production.sqlite")


def candidate(norm, path, season, earned_date=None):
    return dict(
        person_key=PERSON, norm_code=norm, pathway_code=path, rule_version=VERSION,
        model_version="test-model", evaluation_status=ev.QUALIFIED,
        earned_season=season, earned_date=earned_date, evidence_reference=f"test:{norm}:{path}",
        evidence=[dict(type="award", season=season, source="test", record_id=path, source_version="1")],
    )


def approve_for_test(db):
    with db:
        db.execute("UPDATE norm_definitions SET certification_enabled = 1")
        db.execute("UPDATE norm_pathways SET approved_model_version = 'test-model', approval_reference = 'test'")


def apply(db, *rows):
    certify(db, rows, enabled=True, actor="test", review_reference="test review")


def test_distinct_norm_count_idempotency_permanence_and_audit():
    db = make_db()
    sov = candidate("SOV", "two_mvp", 2000, "2000-06-01")
    cns = candidate("CNS", "ten", 2002, "2002-06-01")
    ean = candidate("EAN", "extraordinary", 2005)
    with pytest.raises(PermissionError):
        certify(db, [sov])
    with pytest.raises(PermissionError):
        apply(db, sov)
    approve_for_test(db)
    apply(db, sov, cns, candidate("CNS", "eight_and_four", 2003))
    assert db.execute("SELECT COUNT(*) FROM player_titles").fetchone()[0] == 0
    apply(db, ean, ean)
    first = dict(db.execute("SELECT * FROM player_titles").fetchone())
    assert (first["earned_season"], first["earned_date"], first["date_precision"]) == (2005, None, "season")
    apply(db, candidate("BAS", "two_dpoy", 1999), cns, ean)
    assert dict(db.execute("SELECT * FROM player_titles").fetchone()) == first
    assert db.execute("SELECT COUNT(*) FROM player_norms").fetchone()[0] == 4
    assert db.execute("SELECT COUNT(*) FROM title_norm_evidence").fetchone()[0] == 3
    assert db.execute("SELECT COUNT(*) FROM certification_audit").fetchone()[0] == 5
    for row in db.execute("SELECT evidence_payload, evidence_hash FROM norm_evidence"):
        assert hashlib.sha256(row[0].encode()).hexdigest() == row[1]
    with pytest.raises(sqlite3.IntegrityError), db:
        db.execute("INSERT INTO player_norms (person_key,norm_id,qualifying_pathway,earned_season,"
                   "date_precision,rule_version,evidence_reference) SELECT person_key,norm_id,qualifying_pathway,"
                   "earned_season,date_precision,rule_version,evidence_reference FROM player_norms WHERE earned_date IS NULL")
    with pytest.raises(sqlite3.IntegrityError), db:
        db.execute("INSERT INTO player_titles (person_key,title_id,earned_season,date_precision,rule_version) "
                   "SELECT person_key,title_id,earned_season,date_precision,rule_version FROM player_titles")
    norm_id = db.execute("SELECT player_norm_id FROM player_norms WHERE qualifying_pathway = 'extraordinary'").fetchone()[0]
    revoke_norm(db, norm_id, enabled=True, actor="admin", reason="Invalid source record")
    # The man still holds BAS 1999, SOV 2000 and CNS 2002, so he KEEPS the
    # title and it is re-adjudicated onto the three that remain. The old
    # behaviour withdrew it from someone who still qualified.
    title = dict(db.execute("SELECT * FROM player_titles").fetchone())
    assert (title["certification_status"], title["earned_season"], title["earned_date"]) == (
        "CERTIFIED", 2002, "2002-06-01")
    assert db.execute("SELECT COUNT(*) FROM certification_audit "
                      "WHERE event_type = 'REVOKE_TITLE'").fetchone()[0] == 0
    moved = db.execute("SELECT * FROM certification_audit "
                       "WHERE event_type = 'READJUDICATE_TITLE'").fetchall()
    assert len(moved) == 1
    assert json.loads(moved[0]["previous_values"])["earned_season"] == 2005
    assert json.loads(moved[0]["revised_values"])["earned_season"] == 2002
    assert moved[0]["responsible_actor"] == "admin"
    revoked = db.execute("SELECT * FROM certification_audit "
                         "WHERE event_type = 'REVOKE_NORM'").fetchall()
    assert len(revoked) == 1
    assert json.loads(revoked[0]["previous_values"])["certification_status"] == "CERTIFIED"
    # The withdrawn norm keeps its evidence, and re-certifying it is a
    # no-op: the row is still there, revoked.
    assert db.execute("SELECT COUNT(*) FROM norm_evidence WHERE player_norm_id = ?",
                      (norm_id,)).fetchone()[0] == 1
    apply(db, ean)
    assert db.execute("SELECT certification_status FROM player_norms "
                      "WHERE player_norm_id = ?", (norm_id,)).fetchone()[0] == "REVOKED"


def test_bad_candidate_rolls_back_norms_and_evidence():
    db = make_db()
    approve_for_test(db)
    sov = candidate("SOV", "two_mvp", 2000)
    cns = dict(candidate("CNS", "ten", 2002), rule_version="2.0")
    with pytest.raises(PermissionError):
        apply(db, sov, cns)
    cns = dict(candidate("CNS", "ten", 2002), evidence=[{}])
    with pytest.raises(KeyError):
        apply(db, sov, cns)
    for table in ("player_norms", "player_titles", "norm_evidence", "certification_audit"):
        assert db.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0] == 0


def test_exact_third_norm_date():
    db = make_db()
    approve_for_test(db)
    apply(db, candidate("SOV", "two_mvp", 2000),
          candidate("BAS", "two_dpoy", 2001, "2001-05-10"),
          candidate("CNS", "ten", 2002, "2002-05-08"))
    assert tuple(db.execute("SELECT earned_date, date_precision FROM player_titles").fetchone()) == (
        "2002-05-08", "day"
    )


def test_backtest_reconciles_identities_and_isolates_ledger(tmp_path):
    def record(name, award, year):
        return {"PLAYER / COACH": name, "AWARD": award, "YEAR": year, "TEAM": "Test"}

    people = [{
        "person_key": PERSON, "full_name": "Test Player", "date_of_birth": "1975-01-01",
        "first_season": 2000, "last_season": 2008, "career_seasons": list(range(2000, 2009)),
        "aliases": [],
    }]
    body = json.dumps([
        record("Test Player", "All-Star", 2000),
        record("Test Player", ev.MVP, 2004), record("Test Player", ev.MVP, 2005),
        record("Unmapped Player", ev.DPOY, 2003),
    ]).encode()
    db = open_ledger(tmp_path / "research.sqlite")
    for _ in range(2):
        result = run(people, body, 2008, {"fixture": "test"}, tmp_path, db)
    assert result["recipients"]["SOV"] == 1
    assert result["research_gm"] == 0
    assert result["unresolved_rows"] == 1
    assert db.execute("SELECT COUNT(*) FROM backtest_runs").fetchone()[0] == 1
    assert db.execute("SELECT COUNT(*) FROM norm_evaluations").fetchone()[0] == sum(
        len(entry[2]) for entry in NORMS.values()
    )
    assert json.loads(db.execute(
        "SELECT evidence_reference FROM norm_evaluations WHERE norm_code = 'SOV' AND pathway_code = 'two_mvp'"
    ).fetchone()[0])["source_rows"] == [1, 2]
    assert not db.execute("SELECT name FROM sqlite_master WHERE name = 'player_norms'").fetchone()


def test_single_pathway_approval_is_versioned_audited_and_idempotent():
    from src.nba.titles.certification import approve_pathway

    db = make_db()
    with pytest.raises(PermissionError):
        approve_pathway(db, "CNS", "ten", VERSION, "test-model")
    for _ in range(2):
        approve_pathway(db, "CNS", "ten", VERSION, "test-model", enabled=True,
                        actor="owner", approval_reference="approved evidence")
    assert db.execute("SELECT COUNT(*) FROM certification_audit").fetchone()[0] == 1
    with pytest.raises(PermissionError):
        apply(db, candidate("CNS", "eight_and_four", 2002))
    apply(db, candidate("CNS", "ten", 2002))
    assert db.execute("SELECT COUNT(*) FROM player_norms").fetchone()[0] == 1


def test_roster_extension_preserves_archive_key_and_quarantines_collision():
    from src.nba.titles.award_sources import historical_identities

    archive = [dict(full_name="Test Player", person_key=PERSON, aliases=[])]
    roster = b"""players = [
        [10, 'Player', 'Test', 'Test Player', True],
        [11, 'Player', 'Vintage', 'Vintage Player', False],
        [12, 'Namesake', 'A', 'A Namesake', False],
        [13, 'Namesake', 'A', 'A Namesake', False],
    ]"""
    people, rows = historical_identities(archive, roster)
    assert [p["person_key"] for p in people] == [PERSON, "nba:nba:player:11"]
    assert [r["status"] for r in rows] == [
        "archive_name_match", "nba_roster_only", "ambiguous", "ambiguous"
    ]


def test_official_articles_require_full_requested_coverage():
    from src.nba.titles.award_sources import official_teams, official_winners

    winners = b"<p>1982-83 \xe2\x80\x94 Test Player, Example Team</p>"
    assert official_winners(winners, 1983, ev.DPOY, 1983)[0]["name"] == "Test Player"
    with pytest.raises(ValueError, match="incomplete"):
        official_winners(winners, 1984, ev.DPOY, 1983)
    article = "<p><strong>&gt;</strong> <strong>1968-69</strong></p><p>FIRST TEAM<br>"
    article += "<br>".join(f"• G: Player {i}, Example Team" for i in range(5))
    rows = official_teams(article.encode(), 1969, defensive=True)
    assert {row["name"] for row in rows} == {f"Player {i}" for i in range(5)}


def test_ballot_source_preserves_ties_and_rejects_a_missing_rank():
    from src.nba.titles.award_sources import ballot_rows

    ranks = ["1", "2", "3T", "3T", "5"]
    rows = [
        f'<tr><th data-stat="rank">{rank}</th><td data-stat="player">'
        f'<a href="/players/p/player{i}.html">Player {i}</a></td></tr>'
        for i, rank in enumerate(ranks)
    ]
    table = '<table id="nba_mvp">' + "".join(rows) + '</table>'
    assert [rank for rank, _, _ in ballot_rows(table.encode())] == [1, 2, 3, 3, 5]
    with pytest.raises(ValueError, match="incomplete"):
        ballot_rows(table.replace(">2</th>", ">7</th>").encode())


def test_guide_titles_remain_distinct_from_rank_pathways():
    from src.nba.titles.statistical_sources import guide_champions

    text = """YEARLY
  SCORING
1946-47—1,389   Joe Fulks, Philadelphia                       1946-47—.401   Neighbor, Team
\fSeason AST
  ASSISTS
1946-47—202            Ernie Calverley, Providence
"""
    rows = guide_champions(text, 1947)
    assert [(row["name"], row["basis"]) for row in rows] == [
        ("Joe Fulks", "total"), ("Ernie Calverley", "total")
    ]
    paths = ev.evaluate_player([], {1950, 1951, 1952}, {}, championships={
        "SCR": ({1950, 1951, 1952}, {1950, 1951, 1952}),
        "ARC": ({1951, 1952}, {1950, 1951, 1952}),
    })
    assert paths["SCR", "three_titles"].earned_season == 1952
    assert paths["ARC", "two_titles"].earned_season == 1952
    assert paths["SCR", "top_three"].status == ev.INSUFFICIENT_DATA
    assert paths["ARC", "top_three"].status == ev.INSUFFICIENT_DATA


def test_reviewed_names_are_season_scoped_and_traceable():
    from scripts.backtest_nba_gm import resolve, reviewed_aliases

    crosswalk = [dict(nba_id=7, person_key="", player="Namesake")]
    people = []
    aliases = reviewed_aliases(
        b"source_name,nba_id,first_season,last_season,identity_source\n"
        b"Namesake,7,1990,1990,https://www.nba.com/stats/player/7\n", people, crosswalk,
    )
    rows = [dict(name="Namesake", year=year) for year in (1990, 2010)]
    known, missing = resolve(people, rows, aliases=aliases, ambiguous_names={"namesake"})
    assert known[0]["person_key"] == "nba:nba:player:7"
    assert known[0]["identity_source"].endswith("/7")
    assert missing[0]["year"] == 2010


def test_guide_rank_cutoff_keeps_exact_ties_and_combined_seasons_are_distinct():
    from src.nba.titles.statistical_sources import SCORING, guide_leaderboards

    text = """1969-70 Review: Regular Season
INDIVIDUAL LEADERS
Champion, Team 80 1000 400 2400 30.0
Second, Team 80 900 400 2200 27.5
Third, Team 80 800 400 2000 25.0
Fourth, Team 80 700 400 1800 22.5
Fifth, Team 80 600 400 1600 20.0
Tied, Team 75 575 350 1500 20.0
Seventh, Team 80 500 400 1400 17.5
"""
    champion = dict(year=1970, award=SCORING, basis="per_game", statistic="30.0", name="Champion")
    rows, coverage = guide_leaderboards(text, [champion])
    assert coverage[0]["status"] == "verified"
    assert [row["rank"] for row in rows] == [1, 2, 3, 4, 5, 5]
    rows, coverage = guide_leaderboards(text.rsplit("Seventh", 1)[0], [champion])
    assert not rows
    assert coverage[0]["status"] == "cutoff_unverified"

    career = set(range(1980, 1988))
    title_years = {1980, 1981}
    finishes = {season: 3 for season in range(1980, 1986)}
    arguments = dict(championships={"SCR": (title_years, career)})
    paths = ev.evaluate_player([], career, {}, **arguments,
                               statistical_ranks={"SCR": (finishes, career)})
    assert paths["SCR", "titles_and_top_five"].status == ev.NOT_QUALIFIED
    finishes[1986] = 5
    paths = ev.evaluate_player([], career, {}, **arguments,
                               statistical_ranks={"SCR": (finishes, career)})
    assert paths["SCR", "titles_and_top_five"].earned_season == 1986
    assert paths["SCR", "top_three"].status == ev.NOT_QUALIFIED


# --- administrative correction and re-adjudication -----------------------

def three_norms(db):
    """A certified title on exactly the required three norms."""
    approve_for_test(db)
    apply(db, candidate("SOV", "two_mvp", 2000, "2000-06-01"),
          candidate("BAS", "two_dpoy", 2001, "2001-05-10"),
          candidate("CNS", "ten", 2002, "2002-05-08"))
    return db


def norm_id(db, pathway):
    return db.execute("SELECT player_norm_id FROM player_norms WHERE qualifying_pathway = ?",
                      (pathway,)).fetchone()[0]


def title_row(db):
    return dict(db.execute("SELECT * FROM player_titles").fetchone())


def events(db, kind):
    return db.execute("SELECT COUNT(*) FROM certification_audit WHERE event_type = ?",
                      (kind,)).fetchone()[0]


def test_losing_one_of_exactly_three_norms_withdraws_the_title():
    """The count is the whole basis. Three minus one is not a Grand Master."""
    db = three_norms(make_db())
    revoke_norm(db, norm_id(db, "two_dpoy"), enabled=True, actor="admin",
                reason="Award record withdrawn by the league")
    assert title_row(db)["certification_status"] == "REVOKED"
    assert events(db, "REVOKE_TITLE") == 1
    assert events(db, "READJUDICATE_TITLE") == 0
    # And the title's links to the norms it stood on survive the
    # withdrawal, because the reason may itself be disputed.
    assert db.execute("SELECT COUNT(*) FROM title_norm_evidence").fetchone()[0] == 3


def test_a_revoked_title_returns_when_the_count_is_restored():
    """A later certification re-adjudicates a title that was withdrawn."""
    db = three_norms(make_db())
    revoke_norm(db, norm_id(db, "two_dpoy"), enabled=True, actor="admin", reason="Withdrawn")
    assert title_row(db)["certification_status"] == "REVOKED"
    apply(db, candidate("ASC", "first", 2004, "2004-04-20"))
    restored = title_row(db)
    assert (restored["certification_status"], restored["earned_season"],
            restored["earned_date"]) == ("CERTIFIED", 2004, "2004-04-20")
    # One live row, not a second one: the ledger holds current state and
    # the audit holds the history.
    assert db.execute("SELECT COUNT(*) FROM player_titles").fetchone()[0] == 1
    assert events(db, "READJUDICATE_TITLE") == 1
    # The withdrawn norm is NOT among the three the title now stands on.
    supporting = {row[0] for row in db.execute(
        "SELECT player_norm_id FROM title_norm_evidence")}
    assert norm_id(db, "two_dpoy") not in supporting
    assert len(supporting) == 3


def test_certifying_a_further_norm_never_re_dates_a_held_title():
    """Permanence. An addition is not a finding that the award was wrong."""
    db = three_norms(make_db())
    before = title_row(db)
    assert before["earned_season"] == 2002
    # Earned three seasons EARLIER than the title, and certified after it.
    apply(db, candidate("ASC", "first", 1999, "1999-04-20"))
    assert title_row(db) == before
    assert events(db, "READJUDICATE_TITLE") == 0
    # A correction, on the other hand, re-adjudicates on the whole record,
    # and the 1999 norm is then part of it.
    revoke_norm(db, norm_id(db, "ten"), enabled=True, actor="admin", reason="Source retracted")
    after = title_row(db)
    assert (after["certification_status"], after["earned_season"]) == ("CERTIFIED", 2001)


def test_replacing_a_norm_corrects_it_in_place_and_keeps_the_old_hashes():
    db = three_norms(make_db())
    target = norm_id(db, "ten")
    old_hash = db.execute("SELECT evidence_hash FROM norm_evidence WHERE player_norm_id = ?",
                          (target,)).fetchone()[0]
    # The same norm, on a different approved pathway, in an earlier season.
    corrected = candidate("CNS", "six_consecutive", 1998, "1998-05-08")
    replace_norm(db, target, corrected, enabled=True, actor="admin",
                 reason="Selection count misread from the source")
    row = dict(db.execute("SELECT * FROM player_norms WHERE player_norm_id = ?", (target,)).fetchone())
    assert (row["qualifying_pathway"], row["earned_season"], row["earned_date"],
            row["certification_status"]) == ("six_consecutive", 1998, "1998-05-08", "CERTIFIED")
    # One row a person a norm, still.
    assert db.execute("SELECT COUNT(*) FROM player_norms").fetchone()[0] == 3
    # The superseded evidence is gone from the ledger and recoverable from
    # the audit event, which is where this layer keeps its history.
    hashes = [row[0] for row in db.execute(
        "SELECT evidence_hash FROM norm_evidence WHERE player_norm_id = ?", (target,))]
    assert hashes != [old_hash] and len(hashes) == 1
    event = db.execute("SELECT * FROM certification_audit WHERE event_type = 'REPLACE_NORM'").fetchone()
    assert json.loads(event["previous_values"])["evidence_hashes"] == [old_hash]
    assert json.loads(event["previous_values"])["qualifying_pathway"] == "ten"
    assert json.loads(event["revised_values"])["evidence_hashes"] == hashes
    assert event["reason"] == "Selection count misread from the source"
    # The title moves with it: the third norm is now 2001, not 2002.
    assert (title_row(db)["earned_season"], title_row(db)["earned_date"]) == (2001, "2001-05-10")


def test_a_replacement_is_checked_as_strictly_as_a_certification():
    db = three_norms(make_db())
    target = norm_id(db, "ten")
    for bad, error in (
        (dict(candidate("CNS", "ten", 2002), evaluation_status=ev.NOT_QUALIFIED), PermissionError),
        (dict(candidate("CNS", "ten", 2002), rule_version="2.0"), PermissionError),
        (dict(candidate("CNS", "ten", 2002), model_version="other"), PermissionError),
        (dict(candidate("CNS", "ten", 2002), evidence=[]), ValueError),
        # A date outside the season it claims.
        (candidate("CNS", "ten", 2002, "2004-05-08"), ValueError),
        # A different norm is a revocation and a certification, not one
        # correction.
        (candidate("SOV", "two_mvp", 2002), ValueError),
        # And a different person is not a correction at all.
        (dict(candidate("CNS", "ten", 2002), person_key="nba:espn:player:other"), ValueError),
    ):
        with pytest.raises(error):
            replace_norm(db, target, bad, enabled=True, actor="admin", reason="Correction")
    # Nothing moved, and nothing was audited.
    assert dict(db.execute("SELECT * FROM player_norms WHERE player_norm_id = ?",
                           (target,)).fetchone())["qualifying_pathway"] == "ten"
    assert events(db, "REPLACE_NORM") == 0
    assert title_row(db)["earned_season"] == 2002


def test_a_correction_needs_authorization_a_reason_and_a_live_norm():
    db = three_norms(make_db())
    target = norm_id(db, "ten")
    good = candidate("CNS", "six_consecutive", 1998)
    for kwargs in (dict(enabled=False, actor="admin", reason="Correction"),
                   dict(enabled=True, actor="   ", reason="Correction"),
                   dict(enabled=True, actor="admin", reason="  ")):
        with pytest.raises(PermissionError):
            revoke_norm(db, target, **kwargs)
        with pytest.raises(PermissionError):
            replace_norm(db, target, good, **kwargs)
    with pytest.raises(ValueError, match="No certified norm"):
        revoke_norm(db, 9999, enabled=True, actor="admin", reason="Correction")
    # A norm already withdrawn cannot be withdrawn twice, so a second
    # revocation cannot re-adjudicate a title on a stale basis.
    revoke_norm(db, target, enabled=True, actor="admin", reason="Correction")
    with pytest.raises(ValueError, match="No certified norm"):
        revoke_norm(db, target, enabled=True, actor="admin", reason="Correction")
    with pytest.raises(ValueError, match="No certified norm"):
        replace_norm(db, target, good, enabled=True, actor="admin", reason="Correction")
    assert events(db, "REVOKE_NORM") == 1


def test_one_season_precision_norm_makes_the_completing_day_unknown():
    """The title claims a day only where the completing season is exact."""
    db = make_db()
    approve_for_test(db)
    apply(db, candidate("SOV", "two_mvp", 2000, "2000-06-01"),
          candidate("BAS", "two_dpoy", 2002, "2002-05-10"),
          candidate("CNS", "ten", 2002))
    assert (title_row(db)["earned_date"], title_row(db)["date_precision"]) == (None, "season")
    # Correcting the undated norm into another season leaves the
    # completing season exact, so the day is claimed.
    replace_norm(db, norm_id(db, "ten"), candidate("CNS", "ten", 1999, "1999-05-08"),
                 enabled=True, actor="admin", reason="Season misread")
    assert (title_row(db)["earned_date"], title_row(db)["date_precision"]) == ("2002-05-10", "day")
