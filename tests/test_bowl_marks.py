"""Which bowl a game is, resolved from the provider's own note.

The dangerous answer here is a confident wrong one: a mark is a statement
about the real game, so what these tests pin is that the venue never decides
it, that a season the committed artwork is not correct for gets no mark at
all, and that a slug without a file never reaches the payload.
"""
import json
import sqlite3
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from bowl_marks import ART_DIR, REGISTRY_PATH, build_bowls, load_registry, resolve_bowl  # noqa: E402

REGISTRY = load_registry()


def _db() -> sqlite3.Connection:
    conn = sqlite3.connect(":memory:")
    conn.executescript(
        """
        CREATE TABLE games (game_id INTEGER PRIMARY KEY, season_year INTEGER,
                            notes_text TEXT, venue_text TEXT);
        CREATE TABLE scheduled_games (game_id INTEGER PRIMARY KEY, season_year INTEGER,
                                      notes TEXT, venue TEXT);
        """
    )
    return conn


def test_registry_and_artwork_agree():
    """Every bowl in the registry has a committed mark, and vice versa."""
    slugs = {entry["slug"] for entry in REGISTRY}
    files = {path.stem for path in ART_DIR.glob("*.png")}
    assert slugs, "the registry names no bowls"
    assert slugs == files, f"registry and {ART_DIR} disagree: {slugs ^ files}"
    for entry in REGISTRY:
        assert entry["patterns"], f"{entry['slug']} can never match anything"
        assert entry["name"] and entry["short"]
        assert entry["first_season"] <= (entry["last_season"] or entry["first_season"])


def test_a_note_names_its_bowl():
    assert resolve_bowl("Allstate Sugar Bowl", 2026, REGISTRY) == "sugar"
    # The real note on this season's quarterfinals: the bowl's name is inside
    # a longer playoff sentence, which is why this is a substring match.
    assert resolve_bowl(
        "College Football Playoff Quarterfinal at the Rose Bowl Presented by Prudential",
        2026, REGISTRY) == "rose"
    assert resolve_bowl("Pop-Tarts Bowl", 2026, REGISTRY) == "pop-tarts"


def test_a_venue_is_not_a_bowl():
    """The one mistake this whole module exists to avoid."""
    conn = _db()
    conn.execute("INSERT INTO games VALUES (1, 2026, 'Big Ten Championship', 'Rose Bowl')")
    conn.execute("INSERT INTO scheduled_games VALUES (2, 2026, '', 'Mercedes-Benz Stadium')")
    conn.commit()
    assert build_bowls(conn)["games"] == {}


def test_an_ordinary_game_resolves_to_nothing():
    assert resolve_bowl("", 2026, REGISTRY) is None
    assert resolve_bowl(None, 2026, REGISTRY) is None
    assert resolve_bowl("Rivalry game", 2026, REGISTRY) is None
    # A bowl this project has no artwork for keeps the plain badge.
    assert resolve_bowl("Duke's Mayo Bowl", 2026, REGISTRY) is None


def test_a_season_outside_the_artwork_range_gets_no_mark():
    """Last year's Fiesta Bowl was not the Vrbo Fiesta Bowl's current mark."""
    assert resolve_bowl("Vrbo Fiesta Bowl", 2026, REGISTRY) == "fiesta"
    assert resolve_bowl("Fiesta Bowl", 1998, REGISTRY) is None
    assert resolve_bowl("Fiesta Bowl", 2030, REGISTRY) is None
    # The bound is the registry's, not a constant of this test: read it back
    # so widening the range cannot leave this assertion passing vacuously.
    fiesta = next(e for e in REGISTRY if e["slug"] == "fiesta")
    assert resolve_bowl("Fiesta Bowl", fiesta["first_season"] - 1, REGISTRY) is None


def test_both_tables_are_read_so_a_played_bowl_keeps_its_mark():
    conn = _db()
    conn.execute("INSERT INTO games VALUES (10, 2026, 'Chick-fil-A Peach Bowl', 'x')")
    conn.execute("INSERT INTO scheduled_games VALUES (11, 2026, 'Allstate Sugar Bowl', 'y')")
    conn.commit()
    games = build_bowls(conn)["games"]
    assert games == {"10": "peach", "11": "sugar"}, (
        "a bowl loses its identity when it moves from scheduled to played")


def test_marks_are_cache_stamped_and_only_drawable_bowls_ship(tmp_path):
    conn = _db()
    conn.execute("INSERT INTO scheduled_games VALUES (12, 2026, 'Allstate Sugar Bowl', '')")
    conn.commit()
    registry = tmp_path / "bowls.json"
    registry.write_text(json.dumps({"bowls": [
        {"slug": "sugar", "name": "Allstate Sugar Bowl", "short": "Sugar Bowl",
         "patterns": ["sugar bowl"], "first_season": 2026, "last_season": 2026}]}))
    art = tmp_path / "art"
    art.mkdir()
    # No file yet: a slug the page cannot draw must not reach the payload at
    # all, or a card reserves room for a mark that never loads.
    assert build_bowls(conn, registry, art) == {"marks": {}, "games": {}}

    (art / "sugar.png").write_bytes((ART_DIR / "sugar.png").read_bytes())
    out = build_bowls(conn, registry, art)
    assert out["games"] == {"12": "sugar"}
    src = out["marks"]["sugar"]["src"]
    assert src.startswith("assets/bowls/sugar.png?v=")
    assert len(src.split("?v=")[1]) == 10

    # The stamp is the file's own content, so new artwork invalidates the
    # cached image rather than quietly serving the old one.
    (art / "sugar.png").write_bytes((ART_DIR / "rose.png").read_bytes())
    assert build_bowls(conn, registry, art)["marks"]["sugar"]["src"] != src


def test_the_published_payload_carries_the_block():
    data = json.loads(Path("ui/dashboard_data.json").read_text())
    bowls = data.get("bowls")
    assert bowls, "the committed payload has no bowl block, so no card can draw one"
    for slug, mark in bowls["marks"].items():
        assert (Path("ui") / mark["src"].split("?")[0]).is_file(), slug
    for slug in bowls["games"].values():
        assert slug in bowls["marks"]


def test_the_registry_file_is_the_one_the_module_reads():
    assert REGISTRY_PATH.is_file()
    assert json.loads(REGISTRY_PATH.read_text())["bowls"]


@pytest.mark.parametrize("notes,expected", [
    ("POP-TARTS BOWL", "pop-tarts"),
    ("pop tarts bowl", "pop-tarts"),
    ("Goodyear Cotton Bowl Classic", "cotton"),
    ("Capital One Orange Bowl", "orange"),
])
def test_case_and_spelling_variants(notes, expected):
    assert resolve_bowl(notes, 2026, REGISTRY) == expected


def _claimed_bowls(raw_dir: Path) -> dict[str, list[str]]:
    """Resolve unique 2026 games across the schedule and completed results."""
    import csv

    notes_by_game: dict[str, str] = {}
    # A final game moves from schedule_2026.csv to games_2026.csv. Read
    # completed results last so their notes win if a game is in both exports.
    for filename in ("schedule_2026.csv", "games_2026.csv"):
        with (raw_dir / filename).open(encoding="utf-8", newline="") as source:
            for row in csv.DictReader(source):
                notes_by_game[row["game_id"]] = row["notes"]
    claimed: dict[str, list[str]] = {}
    for game_id, note in notes_by_game.items():
        slug = resolve_bowl(note, 2026, REGISTRY)
        if slug:
            claimed.setdefault(slug, []).append(game_id)
    return claimed


def test_bowl_claims_survive_schedule_to_completed_transition(tmp_path):
    schedule = tmp_path / "schedule_2026.csv"
    completed = tmp_path / "games_2026.csv"
    header = "game_id,notes\n"
    bowl = "1,StaffDNA Cure Bowl\n"
    schedule.write_text(header + bowl, encoding="utf-8")
    completed.write_text(header, encoding="utf-8")
    assert _claimed_bowls(tmp_path) == {"cure": ["1"]}

    # An overlapping snapshot still represents just one game.
    completed.write_text(header + bowl, encoding="utf-8")
    assert _claimed_bowls(tmp_path) == {"cure": ["1"]}

    # Completed results take precedence even if the schedule note is stale.
    schedule.write_text(header + "1,Frisco Bowl\n", encoding="utf-8")
    assert _claimed_bowls(tmp_path) == {"cure": ["1"]}

    schedule.write_text(header, encoding="utf-8")
    assert _claimed_bowls(tmp_path) == {"cure": ["1"]}

    # Different game IDs must still expose a duplicate claim to the caller.
    schedule.write_text(header + "2,StaffDNA Cure Bowl\n", encoding="utf-8")
    assert set(_claimed_bowls(tmp_path)["cure"]) == {"1", "2"}


def test_this_season_s_scheduled_bowls_resolve_to_one_mark_each():
    """The registry against the real schedule and results, not a fixture.

    A pattern is only as good as the note it has to match, and the provider
    writes the sponsor into every one of them ("Isleta New Mexico Bowl",
    "Sheraton Hawai'i Bowl" with an okina). Each bowl we hold artwork for
    must claim exactly one 2026 game, even after it becomes final.
    """
    raw_dir = Path(__file__).resolve().parents[1] / "data/raw"
    claimed = _claimed_bowls(raw_dir)
    for slug, hits in claimed.items():
        assert len(hits) == 1, f"{slug} matched {len(hits)} games: {hits}"
    # The two semifinals (Sugar, Orange) may not yet be on the provider's
    # schedule. They will resolve with no code change when they are.
    unmatched = {slug for slug in (entry["slug"] for entry in REGISTRY)} - set(claimed)
    assert unmatched <= {"sugar", "orange"}, unmatched
