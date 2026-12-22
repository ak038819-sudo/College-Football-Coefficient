"""Which bowl a game IS, and the mark that says so.

A bowl game's own identity -- the Rose Bowl, the Chick-fil-A Peach Bowl -- is
not in anything the site published before this module. The games export knows
only a phase (`bowl` or `cfp`), so Home and the game page could say "Bowl" and
no more, while the provider has carried the bowl's full name on every one of
those games all along, in CFBD's `notes`.

THE MATCH IS ON THE PROVIDER'S NOTES, NEVER THE VENUE. Half the bowls are
played in a stadium named after a different bowl, and the College Football
Playoff quarterfinals ARE the New Year's Six bowls, hosted at those same
stadiums: a venue match would put the Rose Bowl's mark on any game played in
Pasadena. It is also never taken from this project's own bracket, which is an
Elo stand-in for the committee and can disagree with the real field; a mark on
a card is a statement about the real game.

ARTWORK IS DATED, like the team logos. A bowl's mark changes when its sponsor
changes, so an entry states the seasons its committed art is correct for and a
game outside that range gets no mark (the UI falls back to the bowl's name, or
to the plain "Bowl" badge it drew before). Extending a bowl backwards means
finding that season's artwork, not widening the range.

Output (read by the page as `DATA.bowls`):

    {"marks": {slug: {"name", "short", "src"}}, "games": {game_id: slug}}

No per-theme flag, unlike the team logos: measured with src/logo_contrast.py's
rule against this site's two page backgrounds, every one of the seven lockups
has between 23% and 55% of its ink below 3:1 contrast on at least one theme
(the Rose Bowl's black arc on the dark page, the Fiesta Bowl's white field on
the light one). They are drawn for a white background, so the page puts all of
them on the same near-white plate rather than judging them one at a time.
"""
from __future__ import annotations

import hashlib
import json
import sqlite3
from pathlib import Path

REGISTRY_PATH = Path("data/reference/bowls.json")
ART_DIR = Path("ui/assets/bowls")
# Where the page asks for the file, relative to ui/.
ART_URL_PREFIX = "assets/bowls"


def load_registry(path: Path | str = REGISTRY_PATH) -> list[dict]:
    """The committed bowl registry, as a list of entries."""
    data = json.loads(Path(path).read_text(encoding="utf-8"))
    return list(data["bowls"])


def resolve_bowl(notes: str | None, season: int | None, registry: list[dict]) -> str | None:
    """The slug of the bowl those notes name, or None.

    A season outside an entry's artwork range is deliberately not a match:
    the point of the range is that the current mark is wrong for an older
    playing of the same bowl.
    """
    text = (notes or "").lower()
    if not text:
        return None
    hits = []
    for entry in registry:
        if season is not None:
            first, last = entry.get("first_season"), entry.get("last_season")
            if first is not None and season < first:
                continue
            if last is not None and season > last:
                continue
        for pattern in entry["patterns"]:
            if pattern in text:
                hits.append((len(pattern), entry["slug"]))
                break
    if not hits:
        return None
    # Two bowls matching one note would be a registry mistake, not a game that
    # is two bowls: take the longest pattern so the answer is at least stable,
    # and let the caller's check report it.
    hits.sort(reverse=True)
    return hits[0][1]


def _mark(entry: dict, art_dir: Path) -> dict | None:
    path = art_dir / f"{entry['slug']}.png"
    if not path.is_file():
        return None
    raw = path.read_bytes()
    version = hashlib.sha256(raw).hexdigest()[:10]
    return {
        "name": entry["name"],
        "short": entry.get("short", entry["name"]),
        "src": f"{ART_URL_PREFIX}/{entry['slug']}.png?v={version}",
    }


def _rows(conn: sqlite3.Connection) -> list[tuple[int, int, str]]:
    """(game_id, season, notes) for every game that has a note, played or not.

    Two tables, because a game lives in `scheduled_games` until it is played
    and in `games` afterwards, and the two spell the column differently
    (`games.notes_text` was added beside `venue_text`, which `notes` would
    have collided with). A database older than either column simply yields
    nothing from that table.
    """
    out: list[tuple[int, int, str]] = []
    for table, column in (("games", "notes_text"), ("scheduled_games", "notes")):
        exists = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone()
        if not exists:
            continue
        columns = {row[1] for row in conn.execute(f"PRAGMA table_info({table})")}
        if column not in columns:
            continue
        out.extend(conn.execute(
            f"SELECT game_id, season_year, {column} FROM {table} "
            f"WHERE {column} IS NOT NULL AND {column} != ''"))
    return out


def build_bowls(conn: sqlite3.Connection, registry_path: Path | str = REGISTRY_PATH,
                art_dir: Path | str = ART_DIR) -> dict:
    """The bowl block of the dashboard payload.

    Only bowls whose artwork is actually committed reach `marks`, and only
    games that resolve to one of those reach `games`: a slug the page cannot
    draw is worse than no slug, because the card would reserve room for a mark
    that never loads.
    """
    registry = load_registry(registry_path)
    art_dir = Path(art_dir)
    marks = {}
    drawable = []
    for entry in registry:
        mark = _mark(entry, art_dir)
        if mark is None:
            print(f"  bowl {entry['slug']}: no artwork at {art_dir / (entry['slug'] + '.png')}, skipped")
            continue
        marks[entry["slug"]] = mark
        drawable.append(entry)

    games: dict[str, str] = {}
    for game_id, season, notes in _rows(conn):
        slug = resolve_bowl(notes, season, drawable)
        if slug:
            games[str(int(game_id))] = slug
    return {"marks": marks, "games": dict(sorted(games.items(), key=lambda kv: int(kv[0])))}
