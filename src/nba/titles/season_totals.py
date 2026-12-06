"""Scoring and assists leaderboards built from player season totals.

The official NBA Guide gave the research its statistical evidence, but it
gave it as printed tables: the top five scorers and the top three
passers, and only where the page parsed. Fourteen of the eighty seasons
never resolved, and a season that does not resolve is not a negative --
it leaves every player in it unresolved, so a norm that depends on it
cannot be decided either way.

Season totals decide those seasons, and they decide them to any depth,
because a rank is computed rather than read. Two sources carry them:

* `data/nba/gm/player_season_totals.csv`, a pinned archive of the
  Basketball Reference season totals, 1947 through 2022. Its provenance
  and digests are beside it in `player_season_totals.json`.
* Elocast's own committed NBA people export, 2002 onward. That is the
  same data the site already draws, so the later seasons need no new
  source at all.

The two overlap over twenty-one seasons, and `disagreements` is what that
overlap is for. An overlap that is never compared is not corroboration.

THE ERA RULE IS MEASURED, NOT ASSUMED. Neither title was awarded by
average before 1969-70, and from 1969-70 the league requires 70 games or
1,400 points (400 assists) of a qualifying player. Applied that way these
totals reproduce every one of the 160 champions the Guide published --
`champion_agreement` is the check, and `scripts/backtest_nba_gm.py`
refuses a run whose champions disagree.
"""

import csv
import json
import re
from collections import defaultdict
from fractions import Fraction

from src.nba.awards import strict_name

SCORING = "Scoring championship"
ASSISTS = "Assists championship"

# The season from which both titles are decided by average rather than by
# total, and the qualifying minimums that come with it.
PER_GAME_FROM = 1970
FULL_SCHEDULE = 82
MINIMUM_GAMES = 70
MINIMUM_TOTAL = {SCORING: 1400, ASSISTS: 400}
COLUMN = {SCORING: "pts", ASSISTS: "ast"}
# The people export's own positional contract: season rows are
# [season, type, team, games, starts, minutes, *COUNTS], COUNTS beginning
# at points. Season type 0 is the regular season, which is the only one a
# statistical championship counts.
EXPORT_SEASON, EXPORT_TYPE, EXPORT_GAMES = 0, 1, 3
EXPORT_MINUTES = 5
EXPORT_COUNT = {SCORING: 6, ASSISTS: 10}
REGULAR_SEASON = 0
INDEX_FILE = "index.js"
# The id may be NEGATIVE. `src/nba/season_impact.py` files the men whose
# careers predate our box scores under `athlete_id` = -N, so the people
# export writes `-1008.js` beside `10.js`, and a pattern that insisted on
# digits refused every one of them. See
# docs/nba-player-impact-back-to-1974.md.
PAYLOAD = re.compile(r"^window\.NBA_PLAYER=\(window\.NBA_PLAYER\|\|\{\}\);"
                     r"window\.NBA_PLAYER\[-?\d+\]=")


def per_game(season):
    return season >= PER_GAME_FROM


def _entry(season, name, source, games, minutes, points, assists, player=None, team=None):
    return dict(season=season, name=name, source=source, games=games, minutes=minutes,
                pts=points, ast=assists, player_id=player, team=team)


def read_archive(path):
    """One row per player-season from the pinned totals archive.

    A traded player is printed once per club and once as `TOT`; the `TOT`
    row is the season, and the per-club rows are the same points counted
    twice. A player-season split across clubs with no `TOT` row would be
    an incomplete season rather than a small one, so it is an error.
    """
    rows = defaultdict(list)
    for row in csv.DictReader(open(path, newline="")):
        if row["lg"] not in ("NBA", "BAA"):
            continue
        rows[int(row["season"]), row["player_id"]].append(row)
    entries = []
    for (season, player), found in sorted(rows.items()):
        combined = [row for row in found if row["tm"] == "TOT"]
        if len(found) > 1 and len(combined) != 1:
            raise ValueError(f"{len(found)} archive rows and no single total "
                             f"for player {player} in {season}")
        row = combined[0] if combined else found[0]
        entries.append(_entry(season, row["player"], "archive", int(row["g"]),
                              _integer(row["mp"]), _integer(row["pts"]) or 0,
                              _integer(row["ast"]) or 0, player, row["tm"]))
    return entries


def _integer(value):
    if value in (None, "", "NA"):
        return None
    return int(value)


def read_export(directory):
    """One row per player-season from the committed NBA people export.

    A player who changed clubs mid-season has one row per club, and the
    season is their sum. The export carries the postseason in the same
    list, which no statistical championship counts.
    """
    totals = {}
    for path in sorted(directory.glob("*.js")):
        if path.name == INDEX_FILE:
            continue
        text = path.read_text()
        opening = PAYLOAD.match(text)
        if not opening:
            raise ValueError(f"{path.name} is not a people-export player file")
        payload = json.loads(text[opening.end():].rstrip().rstrip(";"))
        name = payload["b"]["n"]
        for row in payload.get("s", []):
            if row[EXPORT_TYPE] != REGULAR_SEASON:
                continue
            season = row[EXPORT_SEASON]
            key = season, payload["b"]["i"]
            entry = totals.setdefault(key, _entry(season, name, "export", 0, 0, 0, 0,
                                                  str(payload["b"]["i"]), None))
            entry["games"] += row[EXPORT_GAMES] or 0
            entry["minutes"] += row[EXPORT_MINUTES] or 0
            entry["pts"] += row[EXPORT_COUNT[SCORING]] or 0
            entry["ast"] += row[EXPORT_COUNT[ASSISTS]] or 0
    return [totals[key] for key in sorted(totals)]


def by_season(entries):
    seasons = defaultdict(list)
    for entry in entries:
        seasons[entry["season"]].append(entry)
    return seasons


def combine(archive, export, *, boundary):
    """The archive below `boundary`, the export at and above it.

    One season never comes from both, because a season half-read from each
    source would rank players against players counted another way.
    """
    chosen = [entry for entry in archive if entry["season"] < boundary]
    chosen += [entry for entry in export if entry["season"] >= boundary]
    return chosen


def disagreements(archive, export, statistic):
    """Where the two sources overlap, what they do not agree about.

    Reported per season and per player, by name, because the two sources
    do not share an identifier.
    """
    seasons = set(by_season(archive)) & set(by_season(export))
    found = []
    for season in sorted(seasons):
        sides = []
        for entries in (archive, export):
            totals = defaultdict(lambda: [0, 0])
            for entry in entries:
                if entry["season"] == season:
                    held = totals[strict_name(entry["name"])]
                    held[0] += entry["games"]
                    held[1] += entry[COLUMN[statistic]]
            sides.append(totals)
        left, right = sides
        for name in sorted(left.keys() | right.keys()):
            if left.get(name) != right.get(name):
                found.append(dict(season=season, statistic=statistic, name=name,
                                  archive=left.get(name), export=right.get(name)))
    return found


def qualified(entries, award, season):
    """The players a championship in this season may be awarded to.

    Before 1969-70 a total is a total and every player holds one. From
    1969-70 the title goes by average, and the league's minimum applies,
    scaled by the season's own schedule where it was shortened -- 1999 and
    2012 were lockouts and 2020 and 2021 were cut short, and in each of
    them the published champion played far fewer than 70 games.
    """
    if not per_game(season):
        return list(entries)
    scheduled = max((entry["games"] for entry in entries), default=0)
    if scheduled >= FULL_SCHEDULE - 2:
        games, total = MINIMUM_GAMES, MINIMUM_TOTAL[award]
        return [entry for entry in entries
                if entry["games"] >= games or entry[COLUMN[award]] >= total]
    share = Fraction(scheduled, FULL_SCHEDULE)
    games = int(share * MINIMUM_GAMES)
    total = int(share * MINIMUM_TOTAL[award])
    return [entry for entry in entries
            if entry["games"] >= games or entry[COLUMN[award]] >= total]


def score(entry, award, season):
    total = entry[COLUMN[award]]
    if not per_game(season):
        return Fraction(total)
    if entry["games"] < 1:
        return None
    return Fraction(total, entry["games"])


def leaderboard(entries, award, season, depth):
    """The season's ranked leaders, ties sharing a competition rank.

    A tie at the cutoff extends it, the same way the Guide's printed
    tables do, so a shared rank never silently drops one of its holders.
    """
    scored = []
    for entry in qualified(entries, award, season):
        value = score(entry, award, season)
        if value is None:
            continue
        scored.append((value, entry))
    scored.sort(key=lambda pair: (-pair[0], strict_name(pair[1]["name"])))
    ranked, rank, previous = [], 0, None
    for position, (value, entry) in enumerate(scored, 1):
        if value != previous:
            if len(ranked) >= depth:
                break
            rank = position
        previous = value
        ranked.append(dict(entry, rank=rank, value=value))
    return ranked


# How deep a board has to go is set by the pathways that read it, not by
# how deep the totals reach: Scoring Crown counts top-five finishes and
# Architect counts top-three ones. Ranking deeper than that would put
# players nobody's norm depends on in front of the identity resolver, and
# one unresolved name is enough to leave a whole season undecided.
DEPTH = {SCORING: 5, ASSISTS: 3}


def build(entries, through, *, depth=None, source="season-totals"):
    """Champion rows and leaderboard rows in the Guide path's own shapes.

    The downstream evaluation reads `year`, `award`, `name`, `rank` and a
    `source_row` whose `:row-1` suffix marks the champion, so these rows
    are made to be read by exactly the code the Guide rows are read by.
    """
    depth = depth or DEPTH
    seasons = by_season(entries)
    champions, boards, coverage = [], [], []
    for award in (SCORING, ASSISTS):
        for season in sorted(seasons):
            if season > through:
                continue
            ranked = leaderboard(seasons[season], award, season, depth[award])
            basis = "per_game" if per_game(season) else "total"
            leaders = [row for row in ranked if row["rank"] == 1]
            if len(leaders) != 1:
                coverage.append(dict(season=season, award=award, page=None,
                                     status="champion_not_unique" if leaders else "no_qualified_player"))
                continue
            held = leaders[0]
            statistic = (printed(held["value"], 1) if basis == "per_game"
                         else str(held[COLUMN[award]]))
            champions.append(dict(year=season, name=held["name"], award=award, team=held["team"],
                                  source_row=f"{source}:{held['source']}:{award}:{season}",
                                  statistic=statistic, basis=basis,
                                  games=held["games"], total=held[COLUMN[award]]))
            for position, row in enumerate(ranked, 1):
                boards.append(dict(year=season, award=award, name=row["name"], rank=row["rank"],
                                   games=row["games"], total=row[COLUMN[award]], basis=basis,
                                   source_row=f"{source}:{row['source']}:{award}:{season}"
                                              f":row-{position}"))
            coverage.append(dict(season=season, award=award, page=None, status="verified"))
    return champions, boards, coverage


def printed(value, digits):
    """A rate as the league prints it: rounded half up, never half even.

    Adrian Dantley averaged 2,452 points in 80 games in 1980-81. That is
    30.65 exactly, which the Guide prints as 30.7 and Python's own round
    gives as 30.6.
    """
    scaled = Fraction(value) * 10 ** digits
    # floor(x + 1/2), exactly, so that a rate ending in 5 rounds up.
    whole = (scaled.numerator * 2 + scaled.denominator) // (scaled.denominator * 2)
    if not digits:
        return str(whole)
    # Written out from the integer rather than formatted from the Fraction:
    # Fraction.__format__ took a float presentation only in Python 3.12, and
    # CI runs 3.11.
    sign = "-" if whole < 0 else ""
    places = 10 ** digits
    return f"{sign}{abs(whole) // places}.{abs(whole) % places:0{digits}d}"


def _as_printed(entry):
    if entry["basis"] != "per_game":
        return Fraction(entry["total"])
    return Fraction(entry["total"], entry["games"])


def _within(value, published):
    """Does the computed rate round to the figure the Guide printed?

    The Guide prints a scoring average to one decimal and sometimes prints
    an assists average to two, so the tolerance is read off the published
    figure rather than fixed.
    """
    digits = len(published.partition(".")[2])
    return abs(value - Fraction(published)) <= Fraction(1, 2 * 10 ** digits)


def champion_agreement(champions, published):
    """Every computed champion against the champion the Guide printed.

    Names are compared after the project's own normalisation and after the
    reviewed aliases, because the two sources spell the same man
    differently -- the Guide's "Nate Archibald" is the roster's "Tiny
    Archibald".
    """
    computed = {(row["award"], row["year"]): row for row in champions}
    rows = []
    for row in published:
        season, award = int(row["year"]), row["award"]
        held = computed.get((award, season))
        rows.append(dict(
            season=season, award=award, published=row["name"],
            published_statistic=row["statistic"].replace(",", ""),
            computed=held["name"] if held else None,
            computed_statistic=held["statistic"] if held else None,
            name_agrees=bool(held) and strict_name(held["name"]) == strict_name(row["name"]),
            statistic_agrees=bool(held) and _within(
                _as_printed(held), row["statistic"].replace(",", "")),
        ))
    return rows
