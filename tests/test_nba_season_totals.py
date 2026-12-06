"""The statistical GM norms' inputs: season totals, era rules and ranks."""

import csv
import json
from fractions import Fraction
from pathlib import Path

import pytest

from scripts import backtest_nba_gm
from src.nba.titles import season_totals as st

ARCHIVE = Path("data/nba/gm/player_season_totals.csv")
PUBLISHED = Path("reports/nba_titles/expanded/statistical_champions.csv")
EXPORT = Path("ui/data/nba/people")
FIELDS = ("seas_id,season,player_id,player,birth_year,pos,age,experience,lg,tm,g,gs,mp,"
          "fg,fga,fg_percent,x3p,x3pa,x3p_percent,x2p,x2pa,x2p_percent,e_fg_percent,"
          "ft,fta,ft_percent,orb,drb,trb,ast,stl,blk,tov,pf,pts").split(",")


def archive_file(path, rows):
    with path.open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=FIELDS)
        writer.writeheader()
        for row in rows:
            writer.writerow({name: row.get(name, "") for name in FIELDS})
    return path


def row(season, player, name, team, games, points, assists, league="NBA"):
    return dict(season=season, player_id=player, player=name, lg=league, tm=team,
                g=games, pts=points, ast=assists, mp=games * 30)


def entry(season, name, games, points=0, assists=0, source="archive"):
    return st._entry(season, name, source, games, games * 30, points, assists, name, "XXX")


def player_file(path, athlete, name, seasons):
    payload = {"b": {"i": athlete, "n": name}, "s": seasons}
    path.write_text("window.NBA_PLAYER=(window.NBA_PLAYER||{});"
                    f"window.NBA_PLAYER[{athlete}]={json.dumps(payload)};")


def season_line(season, kind, games, points, assists, minutes=1000):
    line = [season, kind, 7, games, 0, minutes] + [0] * len(st.EXPORT_COUNT) * 4
    line[st.EXPORT_COUNT[st.SCORING]] = points
    line[st.EXPORT_COUNT[st.ASSISTS]] = assists
    return line


class TestTheArchiveIsReadAsSeasons:
    def test_a_traded_player_is_his_combined_row_and_not_the_sum_of_both(self, tmp_path):
        # The combined row is printed last here, so taking whichever row
        # came first would take a single club's half of the season.
        path = archive_file(tmp_path / "a.csv", [
            row(2000, "1", "Split Man", "AAA", 40, 600, 200),
            row(2000, "1", "Split Man", "BBB", 20, 300, 100),
            row(2000, "1", "Split Man", "TOT", 60, 900, 300),
        ])
        found = st.read_archive(path)
        assert [(item["games"], item["pts"]) for item in found] == [(60, 900)]

    def test_a_season_split_across_clubs_with_no_combined_row_is_an_error(self, tmp_path):
        path = archive_file(tmp_path / "a.csv", [
            row(2000, "1", "Split Man", "AAA", 40, 600, 200),
            row(2000, "1", "Split Man", "BBB", 20, 300, 100),
        ])
        with pytest.raises(ValueError, match="no single total"):
            st.read_archive(path)

    def test_the_other_league_is_left_out(self, tmp_path):
        path = archive_file(tmp_path / "a.csv", [
            row(1972, "1", "NBA Man", "AAA", 80, 2000, 400),
            row(1972, "2", "ABA Man", "BBB", 80, 2400, 400, league="ABA"),
            row(1948, "3", "BAA Man", "CCC", 48, 1000, 100, league="BAA"),
        ])
        assert sorted(item["name"] for item in st.read_archive(path)) == ["BAA Man", "NBA Man"]


class TestTheExportIsReadAsSeasons:
    def test_a_mid_season_move_is_summed_and_the_postseason_is_not_counted(self, tmp_path):
        player_file(tmp_path / "5.js", 5, "Moved Man", [
            season_line(2024, st.REGULAR_SEASON, 40, 600, 200),
            season_line(2024, st.REGULAR_SEASON, 30, 450, 150),
            season_line(2024, 1, 20, 400, 100),
        ])
        found = st.read_export(tmp_path)
        assert [(item["games"], item["pts"], item["ast"]) for item in found] == [(70, 1050, 350)]

    def test_a_player_whose_id_is_negative_is_read_and_not_refused(self, tmp_path):
        """The men from before our box scores are filed under -N.

        `src/nba/season_impact.py` gives a career that predates 2001-02 an
        `athlete_id` of -N, so the people export writes `-1008.js`, and a
        pattern insisting on digits refused every one of them -- which is
        four errors in this file and not a missing statistic.
        """
        player_file(tmp_path / "-1008.js", -1008, "Louie Dampier",
                    [season_line(1977, st.REGULAR_SEASON, 70, 1400, 300)])
        found = st.read_export(tmp_path)
        assert [(item["name"], item["games"]) for item in found] == [
            ("Louie Dampier", 70)]

    def test_a_historical_player_with_no_seasons_contributes_nothing(self, tmp_path):
        """What the real files look like: ratings and an empty season list."""
        player_file(tmp_path / "-1008.js", -1008, "Louie Dampier", [])
        assert st.read_export(tmp_path) == []

    def test_the_index_is_skipped_and_any_other_stray_file_is_not(self, tmp_path):
        player_file(tmp_path / "5.js", 5, "Real Man", [season_line(2024, 0, 70, 1400, 300)])
        (tmp_path / st.INDEX_FILE).write_text("window.NBA_PEOPLE=[];")
        assert len(st.read_export(tmp_path)) == 1
        (tmp_path / "6.js").write_text("window.SOMETHING_ELSE={};")
        with pytest.raises(ValueError, match="not a people-export player file"):
            st.read_export(tmp_path)


class TestTheEraRule:
    def test_before_1969_70_a_total_is_a_total_and_no_minimum_applies(self):
        few = entry(1960, "Brief", 5, points=400)
        many = entry(1960, "Whole", 70, points=1500)
        assert st.qualified([few, many], st.SCORING, 1960) == [few, many]
        board = st.leaderboard([few, many], st.SCORING, 1960, 5)
        assert [item["name"] for item in board] == ["Whole", "Brief"]

    def test_from_1969_70_a_short_season_cannot_win_the_average(self):
        few = entry(1983, "Brief", 11, points=338)
        many = entry(1983, "Whole", 82, points=2326)
        assert [item["name"] for item in st.qualified([few, many], st.SCORING, 1983)] == ["Whole"]
        assert st.leaderboard([few, many], st.SCORING, 1983, 5)[0]["name"] == "Whole"

    def test_the_total_route_admits_a_player_who_misses_the_games(self):
        # The pool's longest season is what says how long the schedule was,
        # so a full season has to be in it for 70-or-1,400 to be the rule.
        full = entry(1983, "Ironman", 82, points=1000)
        prolific = entry(1983, "Prolific", 60, points=1500)
        thin = entry(1983, "Thin", 60, points=1399)
        assert st.qualified([full, prolific, thin], st.SCORING, 1983) == [full, prolific]

    def test_a_shortened_schedule_scales_the_minimum_rather_than_voiding_the_title(self):
        # 1998-99 was 50 games. 70 of 82 is 42 of 50, and the champion
        # played fewer than 70 games in every one of those seasons.
        champion = entry(1999, "Champion", 50, points=1500)
        thin = entry(1999, "Thin", 20, points=700)
        assert [item["name"] for item in st.qualified([champion, thin], st.SCORING, 1999)] \
            == ["Champion"]

    def test_the_assists_minimum_is_its_own_and_not_the_scoring_one(self):
        full = entry(1990, "Ironman", 82, points=800, assists=100)
        passer = entry(1990, "Passer", 60, assists=500, points=600)
        assert st.qualified([full, passer], st.ASSISTS, 1990) == [full, passer]
        assert st.qualified([full, passer], st.SCORING, 1990) == [full]


class TestRanksAndTies:
    def test_players_level_on_the_statistic_share_a_competition_rank(self):
        rows = [entry(1960, "A", 10, points=100), entry(1960, "B", 10, points=100),
                entry(1960, "C", 10, points=90)]
        board = st.leaderboard(rows, st.SCORING, 1960, 5)
        assert [(item["name"], item["rank"]) for item in board] == [("A", 1), ("B", 1), ("C", 3)]

    def test_a_tie_at_the_cutoff_extends_it_rather_than_dropping_a_holder(self):
        rows = [entry(1960, name, 10, points=points) for name, points in
                (("A", 50), ("B", 40), ("C", 30), ("D", 30), ("E", 20))]
        board = st.leaderboard(rows, st.SCORING, 1960, 3)
        assert [item["name"] for item in board] == ["A", "B", "C", "D"]
        assert [item["rank"] for item in board] == [1, 2, 3, 3]

    def test_a_player_who_appeared_in_no_game_has_no_average_to_rank(self):
        # He clears the 1,400-point route, so only the missing divisor can
        # keep him off an average board.
        rows = [entry(1990, "Absent", 0, points=1500), entry(1990, "Present", 82, points=1600)]
        assert [item["name"] for item in st.leaderboard(rows, st.SCORING, 1990, 5)] == ["Present"]


class TestWhatTheLeaguePrints:
    @pytest.mark.parametrize(("total", "games", "printed"), [
        (2452, 80, "30.7"),   # 30.65 exactly: half up, not half even
        (2719, 80, "34.0"),
        (1123, 81, "13.9"),
        (3041, 82, "37.1"),
    ])
    def test_a_rate_ending_in_five_rounds_up(self, total, games, printed):
        assert st.printed(Fraction(total, games), 1) == printed

    def test_the_tolerance_is_read_off_the_published_precision(self):
        value = Fraction(1123, 81)       # 13.8641...
        assert st._within(value, "13.9")
        assert st._within(value, "13.86")
        assert not st._within(value, "13.98")
        # A figure published to two decimals is held to two decimals. Half
        # of one tenth would accept this; half of one hundredth does not.
        assert not st._within(value, "13.90")


class TestTheChampionRowsAreBuiltForTheDownstreamReader:
    def test_the_champion_is_the_row_the_evaluation_reads_as_row_one(self):
        rows = [entry(1960, "A", 10, points=100, assists=50),
                entry(1960, "B", 10, points=90, assists=40)]
        champions, boards, coverage = st.build(rows, 1960)
        scoring = [item for item in boards if item["award"] == st.SCORING]
        assert scoring[0]["source_row"].endswith(":row-1")
        assert [item["name"] for item in champions if item["award"] == st.SCORING] == ["A"]
        assert {item["status"] for item in coverage} == {"verified"}

    def test_a_season_whose_leader_is_tied_is_quarantined_and_not_awarded(self):
        rows = [entry(1960, "A", 10, points=100, assists=50),
                entry(1960, "B", 10, points=100, assists=40)]
        champions, boards, coverage = st.build(rows, 1960)
        scoring = [item for item in coverage if item["award"] == st.SCORING]
        assert [item["award"] for item in champions] == [st.ASSISTS]
        assert {item["award"] for item in boards} == {st.ASSISTS}
        assert [item["status"] for item in scoring] == ["champion_not_unique"]

    def test_a_season_past_the_through_year_is_not_built(self):
        rows = [entry(1960, "A", 10, points=100, assists=50),
                entry(1961, "B", 10, points=100, assists=50)]
        champions, _, _ = st.build(rows, 1960)
        assert {item["year"] for item in champions} == {1960}


class TestTheTwoSourcesAreKeptApartAndCompared:
    def test_one_season_is_never_taken_from_both_sources(self):
        archive = [entry(2022, "Old", 70, points=1400), entry(2023, "Old", 70, points=1400)]
        export = [entry(2022, "New", 70, points=2000, source="export"),
                  entry(2023, "New", 70, points=2000, source="export")]
        combined = st.combine(archive, export, boundary=2023)
        assert {(item["season"], item["source"]) for item in combined} == {
            (2022, "archive"), (2023, "export")}

    def test_the_overlap_reports_a_player_the_two_sources_count_differently(self):
        archive = [entry(2010, "Same", 70, points=1400), entry(2010, "Differs", 70, points=1400)]
        export = [entry(2010, "Same", 70, points=1400, source="export"),
                  entry(2010, "Differs", 68, points=1300, source="export")]
        found = st.disagreements(archive, export, st.SCORING)
        assert [item["name"] for item in found] == ["differs"]
        assert found[0]["archive"] == [70, 1400] and found[0]["export"] == [68, 1300]

    def test_a_season_only_one_source_carries_is_not_called_a_disagreement(self):
        archive = [entry(1960, "Only", 70, points=1400)]
        export = [entry(2010, "Other", 70, points=1400, source="export")]
        assert st.disagreements(archive, export, st.SCORING) == []


@pytest.fixture(scope="module")
def computed():
    entries = st.combine(st.read_archive(ARCHIVE), st.read_export(EXPORT), boundary=2023)
    return st.build(entries, 2026)


@pytest.fixture(scope="module")
def published():
    with PUBLISHED.open(newline="", encoding="utf-8") as file:
        return list(csv.DictReader(file))


class TestTheRealArchive:
    """These run on the committed archive, which is the evidence itself."""

    def test_every_published_champion_is_returned_by_the_measured_era_rule(
            self, computed, published):
        champions, _, _ = computed
        agreement = st.champion_agreement(champions, published)
        assert len(agreement) == 160
        # Three of the 160 are the same man spelled two ways; the reviewed
        # crosswalk resolves all three, and the statistic agrees in each.
        disagreeing = [row for row in agreement if not row["name_agrees"]]
        assert {(row["season"], row["published"], row["computed"]) for row in disagreeing} == {
            (1973, "Nate Archibald", "Tiny Archibald"),
            (1973, "Nate Archibald", "Tiny Archibald"),
            (1980, "Michael Ray Richardson", "Micheal Ray Richardson"),
        }
        assert all(row["statistic_agrees"] for row in disagreeing)

    def test_the_one_figure_that_disagrees_is_the_published_one(self, computed, published):
        champions, _, _ = computed
        agreement = st.champion_agreement(champions, published)
        wrong = [row for row in agreement if not row["statistic_agrees"]]
        # Isiah Thomas had 1,123 assists in 81 games in 1984-85, which is
        # 13.86. The reviewed champions file records the Guide as 13.98.
        assert [(row["season"], row["published"], row["published_statistic"],
                 row["computed_statistic"]) for row in wrong] == [
            (1985, "Isiah Thomas", "13.98", "13.9")]

    def test_both_boards_resolve_in_every_season_the_guide_left_open(self, computed):
        _, _, coverage = computed
        assert len(coverage) == 160
        assert {row["status"] for row in coverage} == {"verified"}

    def test_the_boards_go_exactly_as_deep_as_the_pathways_read(self, computed):
        _, boards, _ = computed
        # The depths are written out, not read back from the module they
        # are meant to pin: Scoring Crown counts top-five finishes and
        # Architect counts top-three ones.
        assert st.DEPTH == {st.SCORING: 5, st.ASSISTS: 3}
        for award, depth in ((st.SCORING, 5), (st.ASSISTS, 3)):
            seasons = {row["year"] for row in boards if row["award"] == award}
            assert len(seasons) == 80
            for season in seasons:
                ranks = [row["rank"] for row in boards
                         if row["award"] == award and row["year"] == season]
                # Deeper only where a tie at the cutoff carried it deeper.
                assert len(ranks) >= depth and max(ranks) <= depth


class TestTheScriptsInput:
    def test_the_overlap_report_compares_the_boards_and_not_only_the_players(self):
        archive = [entry(2010, name, 70, assists=value) for name, value in
                   (("A", 700), ("B", 600), ("C", 500), ("D", 400))]
        export = [entry(2010, name, 70, assists=value, source="export") for name, value in
                  (("A", 700), ("B", 600), ("C", 500), ("D", 10))]
        rows = backtest_nba_gm.overlap_report(archive, export)
        assists = [row for row in rows if row["statistic"] == st.ASSISTS]
        assert [row["board_agrees"] for row in assists] == [True]
        assert assists[0]["players_disagreeing"] == 1
        export[2] = entry(2010, "C", 70, assists=10, source="export")
        changed = [row for row in backtest_nba_gm.overlap_report(archive, export)
                   if row["statistic"] == st.ASSISTS]
        assert changed[0]["board_agrees"] is False

    def test_the_guide_and_the_computed_totals_are_not_both_allowed(self, tmp_path):
        with pytest.raises(SystemExit):
            backtest_nba_gm.main([
                "--people-export", str(EXPORT), "--awards", str(tmp_path / "a.json"),
                "--identity-version", "x", "--through", "2026",
                "--output", str(tmp_path / "out"), "--research-db", str(tmp_path / "r.sqlite"),
                "--season-totals", str(ARCHIVE), "--nba-guide", str(tmp_path / "g.txt"),
            ])

    def test_the_published_check_cannot_be_asked_for_without_the_totals(self, tmp_path):
        with pytest.raises(SystemExit):
            backtest_nba_gm.main([
                "--people-export", str(EXPORT), "--awards", str(tmp_path / "a.json"),
                "--identity-version", "x", "--through", "2026",
                "--output", str(tmp_path / "out"), "--research-db", str(tmp_path / "r.sqlite"),
                "--published-champions", str(PUBLISHED),
            ])
