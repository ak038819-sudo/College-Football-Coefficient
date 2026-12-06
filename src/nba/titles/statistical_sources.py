"""Official NBA Guide statistical championship evidence for research."""

import re
from fractions import Fraction

from src.nba.awards import strict_name

SCORING = "Scoring championship"
ASSISTS = "Assists championship"

# The two columns of each published yearly leaders table have different year
# ranges. Adjacent columns also contain other statistics for the same seasons.
TABLES = {
    SCORING: ("YEARLY", "SCORING", 2013),
    ASSISTS: ("Season AST", "ASSISTS", 1994),
}
PATTERN = re.compile(
    r"(\d{4})-(\d{2})—([\d.,]+)\*?\s{2,}([^,\n]+),"
)


def guide_champions(text, through):
    pages = text.split("\f")
    rows = []
    for award, (anchor, heading, split_year) in TABLES.items():
        matches = [(number, page) for number, page in enumerate(pages, 1)
                   if anchor in page and re.search(rf"(?m)^\s+{heading}(?:\s{{2,}}|$)", page)
                   and ("Joe Fulks" if award == SCORING else "Ernie Calverley") in page]
        if len(matches) != 1:
            raise ValueError(f"Expected one NBA Guide page for {award}")
        page_number, page = matches[0]
        found = {}
        left_started = False
        right_ended = False
        for line in page.splitlines():
            left_started |= bool(re.match(rf"^\s+{heading}(?:\s{{2,}}|$)", line))
            right_ended |= bool(re.search(r"\s{30,}(?:FIELD GOAL PERCENTAGE|STEALS)\s*$", line))
            for match in PATTERN.finditer(line):
                start, end, value, name = match.groups()
                season = int(start) + 1
                if season % 100 != int(end) or not 1947 <= season <= through:
                    continue
                left_column = match.start() < 50
                if (left_column and not left_started) or (not left_column and right_ended):
                    continue
                if left_column != (season < split_year):
                    continue
                # Neither of these statistics was awarded by average before
                # 1969–70. The neighboring categories show decimal rates.
                if ("." in value) != (season >= 1970):
                    continue
                if season in found:
                    raise ValueError(f"Multiple NBA Guide rows for {award} in {season}")
                found[season] = dict(year=season, name=name.strip(), award=award, team=None,
                                     source_row=f"nba-guide:pdf-page-{page_number}:{award}:{season}",
                                     statistic=value, basis="per_game" if season >= 1970 else "total")
        if set(found) != set(range(1947, through + 1)):
            raise ValueError(f"NBA Guide is missing {award} years: "
                             f"{sorted(set(range(1947, through + 1)) - found.keys())}")
        rows.extend(found[season] for season in sorted(found))
    return rows


def _leader_rows(lines, champion, width, depth):
    """Recover one printed leaderboard column and prove its cutoff."""
    pattern = re.compile(
        r"(?P<name>[^,\d]+),[^\d\n]+?"
        r"(?P<numbers>\d+(?:,\d{3})?(?: +[\d.,]+){" + str(width - 1) + r"})"
        r"(?= +[^\d ,.]| *$)"
    )
    per_game = champion["basis"] == "per_game"
    title = champion["statistic"].replace(",", "")

    def read_line(line):
        for match in pattern.finditer(line):
            label = match["name"].strip(" .")
            numbers = match["numbers"].replace(",", "").split()
            if "." not in numbers[-1] or not all(part.isdigit() for part in numbers[:-1]):
                continue
            games, total = int(numbers[0]), int(numbers[-2])
            if games < 1 or total < 1:
                continue
            column = match.start("name") + len(match["name"]) - len(match["name"].lstrip())
            score = Fraction(total, games if per_game else 1)
            yield column, label, score, numbers[-1] if per_game else numbers[-2], games, total

    parsed = [list(read_line(line)) for line in lines]
    # The yearly and season-review tables sometimes print different precision.
    digits = len(title.partition(".")[2])
    tolerance = Fraction(1, 2 * 10**digits) if per_game else 0
    anchors = [(index, col) for index, entries in enumerate(parsed)
               for col, label, score, _, _, _ in entries
               if strict_name(label) == strict_name(champion["name"])
               and abs(score - Fraction(title)) <= tolerance]
    if len(anchors) != 1:
        return [], "champion_anchor_unverified"
    start, column = anchors[0]
    leaders = []
    for offset, rows in enumerate(parsed[start:], start):
        same_column = [row for row in rows if abs(row[0] - column) <= 3]
        if not same_column:
            # The adjacent table can continue when this column is blank. A
            # visible but unreadable player row in this column breaks coverage.
            cell = lines[offset][column:] if column > 15 else lines[offset][:75]
            if re.match(r"\s*[^,]+,", cell):
                return [], "unparsed_leader_row"
            if offset - start > 24:
                break
            continue
        for _, name, value, _, games, total in same_column:
            if leaders and value > leaders[-1][1]:
                return [], "score_order_unverified"
            if len(leaders) >= depth and value < leaders[-1][1]:
                return leaders, "verified"
            if any(strict_name(name) == strict_name(row[0]) for row in leaders):
                return [], "duplicate_leader"
            leaders.append((name, value, games, total))
    return [], "cutoff_unverified"


def guide_leaderboards(text, champions):
    """Return top-five scoring and top-three assists from proven Guide tables."""
    indexed = {}
    for page_number, page in enumerate(text.split("\f"), 1):
        heading = re.search(r"(\d{4})-\d{2} Review: Regular Season", page[:160])
        if heading and ("INDIVIDUAL LEADERS" in page
                        or re.search(r"(?m)(?:^| {12,})ASSISTS(?: {12,}|$)", page)):
            season = int(heading[1]) + 1
            indexed.setdefault(season, []).append((page_number, page))
    output, coverage = [], []
    for champion in champions:
        season, award = champion["year"], champion["award"]
        pages = indexed.get(season, [])
        if not pages:
            coverage.append(dict(season=season, award=award, page=None, status="table_unavailable"))
            continue
        width, depth = (5, 5) if award == SCORING else (3, 3)
        candidates = []
        for page_number, page in pages:
            if award == SCORING and "INDIVIDUAL LEADERS" not in page:
                continue
            lines = page.split("INDIVIDUAL LEADERS", 1)[-1].splitlines()
            leaders, status = _leader_rows(lines, champion, width, depth)
            candidates.append((page_number, leaders, status))
        verified = [entry for entry in candidates if entry[2] == "verified"]
        if len(verified) == 1:
            page_number, leaders, status = verified[0]
        elif len(verified) > 1:
            page_number, leaders, status = None, [], "multiple_verified_tables"
        elif candidates:
            page_number, leaders, status = candidates[0]
        else:
            page_number, leaders, status = None, [], "table_unavailable"
        coverage.append(dict(season=season, award=award, page=page_number, status=status))
        rank, prior = 0, None
        for position, (name, score, games, total) in enumerate(leaders, 1):
            if score != prior:
                rank = position
            prior = score
            output.append(dict(year=season, award=award, name=name, rank=rank, games=games,
                               total=total, basis=champion["basis"],
                               source_row=f"nba-guide:pdf-page-{page_number}:{award}:{season}:row-{position}"))
    return output, coverage
