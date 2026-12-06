"""Research-only adapters for historical award evidence."""

import ast
import hashlib
import re
from collections import Counter, defaultdict
from html import unescape

from src.nba import awards

from .evaluation import MVP

INCOMPLETE_BALLOTS = frozenset({1966, 1967, 1968, 1969, 1971, 1979})


def historical_identities(people, body):
    """Join a unique NBA roster name to one unaliased archive profile.

    NBA-only identities enter the research population. A collision stays
    quarantined, and ESPN remains canonical wherever the profiles match.
    """
    tree = ast.parse(body)
    roster, = (ast.literal_eval(node.value) for node in tree.body
               if isinstance(node, ast.Assign) and any(
                   isinstance(target, ast.Name) and target.id == "players" for target in node.targets))
    archive = defaultdict(list)
    for player in people:
        archive[awards.strict_name(player["full_name"])].append(player)
    counts = Counter(awards.strict_name(row[3]) for row in roster)
    ids = set()
    crosswalk, supplemental = [], []
    for nba_id, _, _, name, _ in roster:
        if not isinstance(nba_id, int) or nba_id <= 0 or nba_id in ids or not name.strip():
            raise ValueError("Invalid or duplicate NBA roster identity")
        ids.add(nba_id)
        normalized = awards.strict_name(name)
        matches = archive[normalized]
        if counts[normalized] != 1 or len(matches) > 1 or (matches and matches[0]["aliases"]):
            canonical, status = "", "ambiguous"
        elif matches:
            canonical, status = matches[0]["person_key"], "archive_name_match"
        else:
            canonical, status = f"nba:nba:player:{nba_id}", "nba_roster_only"
            supplemental.append(dict(person_key=canonical, full_name=name, date_of_birth=None,
                                     first_season=None, last_season=None, career_seasons=[], aliases=[]))
        crosswalk.append(dict(nba_id=nba_id, player=name, person_key=canonical, status=status))
    return people + supplemental, crosswalk


def official_winners(body, through, award, first):
    """Read season-ending year and names from a saved NBA.com winners article."""
    winners = {}
    for ending, name in re.findall(r"<p>\s*(\d{4})-\d{2}\s*—\s*([^,<]+),",
                                    body.decode(), flags=re.IGNORECASE):
        season = int(ending) + 1
        if first <= season <= through:
            label = unescape(name).strip()
            if season in winners and winners[season] != label:
                raise ValueError(f"Conflicting official winners for {season}")
            winners[season] = label
    if set(winners) != set(range(first, through + 1)):
        raise ValueError(f"Official {award} article is incomplete for requested seasons")
    return [dict(year=season, name=name, award=award, team=None,
                 source_row=f"nba.com:{award}:{season}") for season, name in sorted(winners.items())]


def ballot_rows(body):
    """Extract published ranks, preserving ties and source player identifiers."""
    table = re.search(r'<table\b[^>]*\bid="(?:nba_)?mvp"[^>]*>(.*?)</table>', body.decode(), re.DOTALL)
    if table is None:
        raise ValueError("MVP results table missing")
    rows = []
    for row in re.findall(r"<tr\b[^>]*>(.*?)</tr>", table[1], re.DOTALL):
        rank = re.search(r'data-stat="rank"[^>]*>\s*(\d+)(?:T)?\s*</th>', row)
        player = re.search(r'<td\b[^>]*data-stat="player"[^>]*>.*?'
                           r'<a href="/players/[^/]+/([^".]+)\.html">([^<]+)</a>', row, re.DOTALL)
        if rank and player:
            rows.append((int(rank[1]), player[1], unescape(player[2])))
    ranks = [row[0] for row in rows]
    counts = Counter(ranks)
    expected = 1
    for rank, size in sorted(counts.items()):
        if rank != expected:
            raise ValueError("Ballot ranks are incomplete or out of order")
        expected += size
    if ranks != sorted(ranks) or max(ranks, default=0) < 5 or counts[1] != 1:
        raise ValueError("Ballot has no unique winner or lacks documented top-five coverage")
    if len({row[1] for row in rows}) != len(rows):
        raise ValueError("Duplicate ballot player")
    return [row for row in rows if row[0] <= 5]


def load_ballots(directory, through, official, people, resolve):
    winner_by_season = {row["season"]: row["person_key"] for row in official}
    ranks = defaultdict(dict)
    complete = set()
    report = []
    for season in range(1956, through + 1):
        path = directory / f"{season}.html"
        digest, detail = "", ""
        if path.is_file():
            body = path.read_bytes()
            digest = hashlib.sha256(body).hexdigest()
        if season in INCOMPLETE_BALLOTS:
            status = "documented_incomplete"
        elif not digest:
            status = "unavailable"
        else:
            try:
                ballot = ballot_rows(body)
            except ValueError as error:
                status, detail = "unusable", str(error)
            else:
                matched, missing = resolve(people, [
                    dict(year=season, name=name, rank=rank, award=MVP,
                         source_row=source_id) for rank, source_id, name in ballot
                ])
                winner = next((row["person_key"] for row in matched if row["rank"] == 1), None)
                if not winner or winner != winner_by_season.get(season):
                    status = "official_winner_unconfirmed"
                elif len({row["person_key"] for row in matched}) != len(matched):
                    status = "duplicate_resolved_identity"
                else:
                    status = "partial_identity" if missing else "complete_top_five"
                    detail = "; ".join(row["name"] for row in missing)
                    if not missing:
                        complete.add(season)
                    for row in matched:
                        ranks[row["person_key"]][season] = (row["rank"], row["source_row"])
        report.append(dict(season=season, status=status, detail=detail, sha256=digest))
    return ranks, complete, report


def official_teams(body, through, *, defensive=False):
    """Extract the NBA's published team selections with minimum slot checks."""
    text = re.split(r'<h3[^>]*>Related</h3>', body.decode(), maxsplit=1)[0]
    text = re.sub(r"<(?:br\b[^>]*|/?p\b[^>]*)>", "\n", text, flags=re.IGNORECASE)
    lines = [unescape(re.sub(r"<[^>]+>", "", line)).strip() for line in text.splitlines()]
    season, team = None, None
    prefix = "All-Defensive" if defensive else "All-NBA"
    required = {f"{prefix} First Team": 1969} if defensive else {
        "All-NBA First Team": 1947, "All-NBA Second Team": 1947, "All-NBA Third Team": 1989,
    }
    counts = defaultdict(set)
    for line in lines:
        date = re.fullmatch(r">\s*(\d{4})-\d{2}", line)
        if date:
            season, team = int(date[1]) + 1, None
        else:
            heading = re.match(r"^(FIRST|SECOND|THIRD) TEAM\b", line)
            if heading:
                team = f"{prefix} {heading[1].title()} Team"
                line = line[heading.end():].strip()
            if not line.startswith(("•", "·")):
                continue
            line = re.sub(r"^\s*[•·]\s*(?:[FCG](?:[-/][FCG])?\s*:\s*)?", "", line)
            player = re.match(r"^([^,]+),", line) or re.match(r"^(.+?)\. [A-Z]", line)
            if player and season and team in required and required[team] <= season <= through:
                counts[team, season].add(player[1].strip())
    rows = []
    for team, first in required.items():
        for season in range(first, through + 1):
            names = counts[team, season]
            if len(names) < 5:
                raise ValueError(f"Official {team} article has only {len(names)} names for {season}")
            for name in sorted(names):
                rows.append(dict(year=season, name=name, award=team, team=None,
                                 source_row=f"nba.com:{team}:{season}:{name}"))
    return rows
