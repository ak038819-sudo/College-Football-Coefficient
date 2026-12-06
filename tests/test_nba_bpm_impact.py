"""The BPM impact layer: the archive it reads, the fit, and its scoring."""

import csv
import json
import sqlite3

import pytest

from src.nba import bpm_impact, fit_bpm_impact
from src.nba.awards import strict_name

FIELDS = ("seas_id,season,player_id,player,birth_year,pos,age,experience,lg,tm,g,mp,per,"
          "ts_percent,x3p_ar,f_tr,orb_percent,drb_percent,trb_percent,ast_percent,"
          "stl_percent,blk_percent,tov_percent,usg_percent,ows,dws,ws,ws_48,obpm,dbpm,"
          "bpm,vorp").split(",")
ARCHIVE = "data/nba/impact/player_advanced.csv"


def archive_file(path, rows):
    with path.open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=FIELDS)
        writer.writeheader()
        for row in rows:
            writer.writerow({name: row.get(name, "") for name in FIELDS})
    return path


def row(season, player, name, team="AAA", *, bpm=1.0, obpm=0.8, dbpm=0.2,
        league="NBA", games=70, minutes=2000):
    return dict(season=season, player_id=player, player=name, lg=league, tm=team,
                g=games, mp=minutes, bpm=bpm, obpm=obpm, dbpm=dbpm)


def config(offense=(0.7, 0.1), defense=(0.5, -0.2)):
    return {"model": {
        "offense": {"feature": "obpm", "slope": offense[0], "intercept": offense[1]},
        "defense": {"feature": "dbpm", "slope": defense[0], "intercept": defense[1]},
    }}


class TestTheArchiveItReads:
    def test_the_combined_row_is_the_season_for_a_traded_player(self, tmp_path):
        # The combined row is printed FIRST here and LAST below, so
        # neither "keep the first" nor "keep the last" can pass for the
        # rule, which is "keep the combined one".
        for order in (0, 2):
            clubs = [row(1990, "1", "Split Man", "AAA", bpm=9.0, obpm=9.0, dbpm=0.0),
                     row(1990, "1", "Split Man", "BBB", bpm=-9.0, obpm=-9.0, dbpm=0.0)]
            clubs.insert(order, row(1990, "1", "Split Man", bpm_impact.COMBINED_TEAM,
                                    bpm=1.5, obpm=1.0, dbpm=0.5))
            path = archive_file(tmp_path / f"a{order}.csv", clubs)
            found = bpm_impact.read_archive(path)
            assert [(entry["bpm"], entry["obpm"]) for entry in found] == [(1.5, 1.0)]

    def test_the_seasons_our_own_archive_owns_are_not_returned(self, tmp_path):
        path = archive_file(tmp_path / "a.csv", [
            row(2001, "1", "Before"), row(2002, "2", "After"), row(2010, "3", "Later"),
        ])
        assert [entry["player"] for entry in bpm_impact.read_archive(path)] == ["Before"]

    def test_a_season_before_the_statistic_existed_is_not_returned(self, tmp_path):
        path = archive_file(tmp_path / "a.csv", [
            row(1973, "1", "Too Early"), row(1974, "2", "First"),
        ])
        assert [entry["player"] for entry in bpm_impact.read_archive(path)] == ["First"]

    def test_a_row_with_no_box_plus_minus_is_not_a_zero(self, tmp_path):
        path = archive_file(tmp_path / "a.csv", [
            row(1990, "1", "Graded"), dict(row(1990, "2", "Ungraded"), bpm="NA"),
        ])
        assert [entry["player"] for entry in bpm_impact.read_archive(path)] == ["Graded"]

    def test_the_other_league_is_left_out(self, tmp_path):
        path = archive_file(tmp_path / "a.csv", [
            row(1990, "1", "Ours"), row(1990, "2", "Theirs", league="ABA"),
        ])
        assert [entry["player"] for entry in bpm_impact.read_archive(path)] == ["Ours"]

    def test_the_real_archive_reaches_1974_and_stops_where_ours_begins(self):
        found = bpm_impact.read_archive(ARCHIVE)
        covered = bpm_impact.seasons(found)
        assert (min(covered), max(covered)) == (1974, 2001)
        assert len(covered) == 28
        assert all(entry["obpm"] is not None and entry["dbpm"] is not None
                   for entry in found)


class TestTheConfigIsCheckedAgainstTheCode:
    def test_a_config_fitted_on_another_column_is_refused(self, tmp_path):
        path = tmp_path / "c.json"
        broken = config()
        broken["model"]["defense"]["feature"] = "vorp"
        path.write_text(json.dumps(broken))
        with pytest.raises(bpm_impact.BpmImpactError, match="fitted defense on 'vorp'"):
            bpm_impact.load(path)

    def test_a_config_with_no_slope_is_refused(self, tmp_path):
        path = tmp_path / "c.json"
        broken = config()
        del broken["model"]["offense"]["slope"]
        path.write_text(json.dumps(broken))
        with pytest.raises(bpm_impact.BpmImpactError, match="no offense slope"):
            bpm_impact.load(path)

    def test_a_missing_config_names_the_fitter(self, tmp_path):
        with pytest.raises(bpm_impact.BpmImpactError, match="fit_bpm_impact"):
            bpm_impact.load(tmp_path / "absent.json")


class TestTheGrade:
    def test_each_side_is_rescaled_by_its_own_line(self):
        entry = dict(obpm=2.0, dbpm=-1.0)
        assert bpm_impact.grade(entry, config()) == {
            "offense": 0.7 * 2.0 + 0.1, "defense": 0.5 * -1.0 - 0.2}

    def test_a_season_missing_one_half_is_not_graded_from_the_other(self):
        assert bpm_impact.grade(dict(obpm=2.0, dbpm=None), config()) is None
        assert bpm_impact.grade(dict(obpm=None, dbpm=1.0), config()) is None


# strict_name keeps only letters, so a fixture name has to be made of them:
# "p0" and "p1" both normalise to "p" and would join as one man.
def label(index):
    letters = "abcdefghijklmnopqrstuvwxyz"
    return f"player {letters[index % 26]}{letters[index // 26]}"


def measured(season, name, offense, defense, *, possessions=2000.0, games=70):
    # measured_seasons normalises the name as it reads it, so a fixture
    # standing in for its rows has to carry the normalised form too.
    return dict(season=season, person_key=f"nba:espn:player:{name}",
                name=strict_name(name), offense=offense, defense=defense,
                offense_possessions=possessions, defense_possessions=possessions,
                graded_games=games)


class TestTheFit:
    def test_it_recovers_a_line_the_data_was_built_from(self):
        rows, archive = [], []
        for index in range(40):
            value = index / 10
            rows.append(measured(2019 + index % 4, label(index),
                                 0.75 * value + 0.1, 0.5 * value - 0.2))
            archive.append(row(2019 + index % 4, str(index), label(index),
                               obpm=value, dbpm=value))
        config = fit_bpm_impact.fit(rows, [bpm_impact._entry(entry) for entry in archive])
        assert config["model"]["offense"]["slope"] == pytest.approx(0.75)
        assert config["model"]["offense"]["intercept"] == pytest.approx(0.1)
        assert config["model"]["defense"]["slope"] == pytest.approx(0.5)
        assert config["model"]["defense"]["intercept"] == pytest.approx(-0.2)
        assert config["overlap_player_seasons"] == 40

    def test_it_is_scored_on_a_season_it_did_not_see(self):
        # Three seasons follow one line and 2022 follows its mirror image.
        # A model that had seen 2022 would be pulled towards it and score
        # it far better than one fitted on the other three, so the
        # held-out slope is what separates the two.
        rows, archive = [], []
        for index in range(60):
            season = 2019 + index % 4
            value = index / 10
            grade = -2.0 * value if season == 2022 else 2.0 * value
            rows.append(measured(season, label(index), grade, grade))
            archive.append(row(season, str(index), label(index), obpm=value, dbpm=value))
        config = fit_bpm_impact.fit(rows, [bpm_impact._entry(entry) for entry in archive])
        held = {entry["season"]: entry for entry in config["validation"]["offense"]}
        assert sorted(held) == [2019, 2020, 2021, 2022]
        assert sum(entry["rows"] for entry in held.values()) == 60
        # Fitted on the three clean seasons alone, the slope is exactly
        # theirs. A fit that kept 2022 in would be dragged towards the
        # mirror and land near half of it.
        assert held[2022]["slope"] == pytest.approx(2.0)
        assert held[2022]["median_absolute_error"] > 1.0

    def test_a_name_in_two_player_seasons_of_one_season_is_dropped_not_guessed(self):
        rows = [measured(2019, "twin", 1.0, 1.0), measured(2019, "lone", 2.0, 2.0)]
        archive = [bpm_impact._entry(entry) for entry in (
            row(2019, "1", "twin", obpm=1.0, dbpm=1.0),
            row(2019, "2", "twin", "BBB", obpm=9.0, dbpm=9.0),
            row(2019, "3", "lone", obpm=2.0, dbpm=2.0),
        )]
        joined, dropped = fit_bpm_impact.pair(rows, archive)
        assert [entry["name"] for entry in joined] == ["lone"]
        assert dropped == {"ambiguous_name": 1, "outside_archive_seasons": 0,
                           "absent_from_archive": 0}

    def test_a_season_the_archive_does_not_reach_is_not_an_ambiguous_name(self):
        # The archive ends after 2021-22 and the grades run to the current
        # season, so most unjoined rows are simply out of its range.
        # Calling those ambiguous reported more dropped than joined.
        rows = [measured(2019, "player a", 1.0, 1.0),
                measured(2025, "player a", 1.0, 1.0)]
        archive = [bpm_impact._entry(row(2019, "1", "player a"))]
        joined, dropped = fit_bpm_impact.pair(rows, archive)
        assert [entry["season"] for entry in joined] == [2019]
        assert dropped == {"outside_archive_seasons": 1, "ambiguous_name": 0,
                           "absent_from_archive": 0}

    def test_a_man_the_archive_simply_does_not_carry_is_counted_as_absent(self):
        rows = [measured(2019, "player a", 1.0, 1.0),
                measured(2019, "player b", 1.0, 1.0)]
        archive = [bpm_impact._entry(row(2019, "1", "player a"))]
        joined, dropped = fit_bpm_impact.pair(rows, archive)
        assert [entry["name"] for entry in joined] == ["playera"]
        assert dropped == {"absent_from_archive": 1, "ambiguous_name": 0,
                           "outside_archive_seasons": 0}

    def test_no_season_in_common_is_an_error_rather_than_an_empty_model(self):
        rows = [measured(2019, "player a", 1.0, 1.0)]
        archive = [bpm_impact._entry(row(1990, "1", "player a"))]
        with pytest.raises(ValueError, match="no season and name in common"):
            fit_bpm_impact.fit(rows, archive)

    def test_a_feature_that_does_not_vary_is_an_error_and_not_a_zero_slope(self):
        rows = [measured(2019, label(i), i, i) for i in range(5)]
        archive = [bpm_impact._entry(row(2019, str(i), label(i), obpm=1.0, dbpm=1.0))
                   for i in range(5)]
        with pytest.raises(ValueError, match="does not vary"):
            fit_bpm_impact.fit(rows, archive)


class TestTheMeasuredTarget:
    def columns(self, connection):
        connection.executescript("""
            CREATE TABLE person (person_key TEXT PRIMARY KEY, full_name TEXT);
            CREATE TABLE player_net_points (
                person_key TEXT, game_key TEXT, season INTEGER, evidence TEXT,
                played INTEGER, offense_net_points REAL, defense_net_points REAL,
                offense_team_possessions REAL, defense_team_possessions REAL);
        """)

    def test_the_target_is_the_seasons_own_possessions_weighted_grade(self):
        connection = sqlite3.connect(":memory:")
        connection.row_factory = sqlite3.Row
        self.columns(connection)
        connection.execute("INSERT INTO person VALUES ('k', 'Some One')")
        # Two games of very different size: a mean that ignored possessions
        # would return 5.5 rather than the weighted 1.9.
        for game, points, possessions in (("g1", 1, 900), ("g2", 10, 100)):
            connection.execute(
                "INSERT INTO player_net_points VALUES ('k', ?, 2019, ?, 1, ?, ?, ?, ?)",
                (game, fit_bpm_impact.MEASURED, points, points, possessions, possessions))
        found = fit_bpm_impact.measured_seasons(connection)
        assert len(found) == 1
        assert found[0]["offense"] == pytest.approx(100 * 11 / 1000)
        assert found[0]["graded_games"] == 2

    def test_an_estimated_grade_is_never_the_target(self):
        connection = sqlite3.connect(":memory:")
        connection.row_factory = sqlite3.Row
        self.columns(connection)
        connection.execute("INSERT INTO person VALUES ('k', 'Some One')")
        connection.execute(
            "INSERT INTO player_net_points VALUES ('k', 'g', 2019, 'estimated-box', 1,"
            " 1, 1, 2000, 2000)")
        assert fit_bpm_impact.measured_seasons(connection) == []

    def test_a_season_too_thin_on_one_side_is_not_evidence(self):
        connection = sqlite3.connect(":memory:")
        connection.row_factory = sqlite3.Row
        self.columns(connection)
        connection.execute("INSERT INTO person VALUES ('k', 'Some One')")
        connection.execute(
            "INSERT INTO player_net_points VALUES ('k', 'g', 2019, ?, 1, 1, 1, 2000, ?)",
            (fit_bpm_impact.MEASURED, fit_bpm_impact.MINIMUM_POSSESSIONS - 1))
        assert fit_bpm_impact.measured_seasons(connection) == []


class TestTheWorkflowThatRunsTheFit:
    """The fit runs in CI because the archive it fits against is not committed."""

    @staticmethod
    def workflow():
        from pathlib import Path
        return Path(".github/workflows/nba-refresh.yml").read_text(encoding="utf-8")

    def test_the_fit_is_off_unless_it_is_asked_for(self):
        import yaml
        parsed = yaml.safe_load(self.workflow())
        triggers = parsed[[key for key in parsed if str(key) in ("on", "True")][0]]
        entry = triggers["workflow_dispatch"]["inputs"]["fit_bpm"]
        assert entry["default"] is False
        step = [one for job in parsed["jobs"].values() for one in job["steps"]
                if "Box Plus/Minus" in (one.get("name") or "")]
        assert len(step) == 1
        assert step[0]["if"].strip() == "${{ inputs.fit_bpm }}"

    def test_the_fit_writes_nothing_from_the_pipeline(self):
        import yaml
        parsed = yaml.safe_load(self.workflow())
        step = [one for job in parsed["jobs"].values() for one in job["steps"]
                if "Box Plus/Minus" in (one.get("name") or "")][0]
        # A scheduled refit would silently change what fifty years of
        # historical ratings mean, so the step may only report. The flag
        # has to be on the COMMAND: the comment above it says --dry-run
        # too, and asserting against the whole block passed without it.
        commands = [line for line in step["run"].splitlines()
                    if line.strip() and not line.strip().startswith("#")]
        invocation = [line for line in commands if "fit_bpm_impact" in line]
        assert len(invocation) == 1
        assert "--dry-run" in invocation[0]
        assert "set -o pipefail" in "\n".join(commands)

    def test_the_fit_runs_after_the_target_it_fits_against(self):
        import yaml
        parsed = yaml.safe_load(self.workflow())
        names = [one.get("name") or "" for job in parsed["jobs"].values()
                 for one in job["steps"]]
        imported = [index for index, name in enumerate(names) if "net points" in name]
        fitted = [index for index, name in enumerate(names) if "Box Plus/Minus" in name]
        replayed = [index for index, name in enumerate(names)
                    if name == "Replay the player rating"]
        assert imported and fitted and replayed
        assert max(imported) < fitted[0] < replayed[0]


class TestWhatCountsAsEvidence:
    def test_a_season_of_a_few_minutes_is_not_evidence(self):
        entries = [
            dict(minutes=bpm_impact.ELIGIBLE_MINUTES, player="Enough"),
            dict(minutes=bpm_impact.ELIGIBLE_MINUTES - 1, player="Too thin"),
        ]
        assert [entry["player"] for entry in bpm_impact.qualified(entries)] == ["Enough"]

    def test_a_season_with_no_minutes_recorded_is_not_admitted_as_a_zero(self):
        entries = [dict(minutes=None, player="Unknown")]
        assert bpm_impact.qualified(entries) == []

    def test_the_floor_is_the_one_the_replay_ranks_on(self):
        from src.nba import player_elo
        # 500 minutes, written out rather than compared to itself: the two
        # constants must agree, and the number is what the measurement in
        # bpm_impact's own comment was taken at.
        assert bpm_impact.ELIGIBLE_MINUTES == 500.0
        assert player_elo.ELIGIBLE_MINUTES == bpm_impact.ELIGIBLE_MINUTES

    def test_the_floor_brings_the_real_archive_onto_the_measured_scale(self):
        import statistics
        config = bpm_impact.load()
        entries = bpm_impact.read_archive(ARCHIVE)
        graded = [bpm_impact.grade(entry, config) for entry in entries]
        ungated = [row["offense"] + row["defense"] for row in graded if row]
        # Ungated, BPM over a few minutes is wild rather than small.
        assert max(abs(value) for value in ungated) > 50
        kept = bpm_impact.qualified(entries)
        values = [bpm_impact.grade(entry, config) for entry in kept]
        totals = [row["offense"] + row["defense"] for row in values if row]
        assert len(totals) > 7000
        # ESPN's measured grades have a spread near 2 and maxima near 9.
        assert statistics.stdev(totals) < 2.5
        assert max(abs(value) for value in totals) < 10
