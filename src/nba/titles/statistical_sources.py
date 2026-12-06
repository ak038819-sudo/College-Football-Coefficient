"""Official NBA Guide statistical championship evidence for research."""

import re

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
