"""Which franchise of ours played a historical game, and which never became one.

The extract (`src/nba/historical_games.py`) carries the provider's own team
ids. This module is the only place that decides what they mean, and it
decides by a WRITTEN-DOWN CROSSWALK rather than by matching names, because
the name is not the team: two different franchises in this archive are both
spelled "Baltimore Bullets" and two are both spelled "Denver Nuggets", and
joining on the name would merge a franchise that folded in 1954 with one
that was founded in 1963.

An id this module has never seen is a REFUSAL, not a row to drop. A
franchise nobody has ruled on is a thing a person should look at.

## The one judgement call, and it is visible on the site

Provider team 1610612766 is spelled "Charlotte Hornets" and holds the
1988-89 to 2001-02 Charlotte games. Two clubs can claim them. The
franchise that played them moved to New Orleans in 2002 and is the
Pelicans today, which is where our own feed files the 2001-02 Charlotte
season; the NBA instead credits that history to today's Charlotte
Hornets, an expansion club of 2004-05 that was given the name and the
record back in 2014.

AUSTIN RULED ON 2026-12-03: follow the NBA's own attribution. The games
resolve to ESPN team 30, and the Hornets' history here runs from 1988-89.

What that costs is worth stating, because it is visible: the Pelicans'
unbroken run of games is split at 2002, so their rating here begins in
2002-03 rather than carrying Charlotte's form forward, and the Hornets'
begins in 1988-89 with a fourteen-year gap before their 2004-05 expansion
season. Both are what the league's own books say.

Setting `CHARLOTTE_BEFORE_2002` back to 3 follows the club that played
the games instead, and is the whole of the change.

## Why the defunct clubs get our own namespace

Fifteen clubs played in this period and never reached our feed, so they
have no ESPN id and `identity.team_key` rightly refuses them. They are
keyed in the PROVIDER's namespace instead — `nba:nba:team:1610610025` —
which says plainly that the only id they have is the NBA's own.
"""

from __future__ import annotations

SPORT = 'nba'
# Our feed's namespace is `nba:espn:…`. These clubs exist only in the NBA's
# own id space, and the key says so rather than implying an ESPN id that
# was never issued.
HISTORICAL_PROVIDER = 'nba'
ESPN_PROVIDER = 'espn'

# See the module note. Austin's ruling: the NBA's own attribution. Set
# this to 3 to follow the club that played the games instead.
CHARLOTTE_BEFORE_2002 = 30

# Provider team id -> our ESPN team id. Every one of the twenty-nine
# franchises that played before 2001-02 and still exists. The names in the
# comments are every name the provider uses for that id, so that a reader
# can check the line rather than trust it.
FRANCHISE_CROSSWALK = {
    1610612737: 1,    # Tri-Cities Blackhawks / Milwaukee / St. Louis / Atlanta
    1610612738: 2,    # Boston Celtics
    1610612739: 5,    # Cleveland Cavaliers
    1610612741: 4,    # Chicago Bulls
    1610612742: 6,    # Dallas Mavericks
    1610612743: 7,    # Denver Nuggets (the 1976 ABA arrival, not the 1949 club)
    1610612744: 9,    # Philadelphia / San Francisco / Golden State Warriors
    1610612745: 10,   # San Diego / Houston Rockets
    1610612746: 12,   # Buffalo Braves / San Diego / Los Angeles Clippers
    1610612747: 13,   # Minneapolis / Los Angeles Lakers
    1610612748: 14,   # Miami Heat
    1610612749: 15,   # Milwaukee Bucks
    1610612750: 16,   # Minnesota Timberwolves
    1610612751: 17,   # New Jersey Nets -> Brooklyn
    1610612752: 18,   # New York Knicks
    1610612753: 19,   # Orlando Magic
    1610612754: 11,   # Indiana Pacers
    1610612755: 20,   # Syracuse Nationals -> Philadelphia 76ers
    1610612756: 21,   # Phoenix Suns
    1610612757: 22,   # Portland Trail Blazers
    1610612758: 23,   # Rochester / Cincinnati Royals -> Kansas City -> Sacramento
    1610612759: 24,   # San Antonio Spurs
    1610612760: 25,   # Seattle SuperSonics -> Oklahoma City
    1610612761: 28,   # Toronto Raptors
    1610612762: 26,   # New Orleans Jazz -> Utah
    1610612763: 29,   # Vancouver Grizzlies -> Memphis
    1610612764: 27,   # Chicago Zephyrs / Baltimore / Capital / Washington
    1610612765: 8,    # Ft. Wayne Zollner Pistons -> Detroit
    1610612766: CHARLOTTE_BEFORE_2002,   # Charlotte Hornets, 1989-2002
}

# The clubs that folded. The name is the PROVIDER's spelling, kept verbatim
# rather than corrected, because this archive's job is to record what the
# source said; `location` and `nickname` are split from it so a page can
# show them the way it shows every other club.
DEFUNCT_CLUBS = {
    1610610023: ('Anderson', 'Packers', 'AND'),
    1610610024: ('Baltimore', 'Bullets', 'BAL'),
    1610610025: ('Chicago', 'Stags', 'CHS'),
    1610610026: ('Cleveland', 'Rebels', 'CLR'),
    1610610027: ('Denver', 'Nuggets', 'DNN'),
    1610610028: ('Detroit', 'Falcons', 'DTF'),
    1610610029: ('Indianapolis', 'Jets', 'INJ'),
    1610610030: ('Indianapolis', 'Olympians', 'INO'),
    1610610031: ('Pittsburgh', 'Ironmen', 'PIT'),
    1610610032: ('Providence', 'Steamrollers', 'PRO'),
    1610610033: ('Sheboygan', 'Redskins', 'SHE'),
    1610610034: ('St. Louis', 'Bombers', 'STB'),
    1610610035: ('Toronto', 'Huskies', 'TOH'),
    1610610036: ('Washington', 'Capitols', 'WAC'),
    1610610037: ('Waterloo', 'Hawks', 'WAT'),
}

FRANCHISE = 'franchise'
DEFUNCT = 'defunct'


class UnknownTeam(ValueError):
    """A provider team id nobody has ruled on."""


def historical_team_key(provider_id) -> str:
    return f'{SPORT}:{HISTORICAL_PROVIDER}:team:{int(provider_id)}'


def espn_team_key(team_id) -> str:
    return f'{SPORT}:{ESPN_PROVIDER}:team:{int(team_id)}'


def resolve(provider_id) -> dict:
    """What this provider team is, in our terms.

    Returns the key and the id a game row should store, and which kind of
    club it is. Raises on anything unruled, so a club the provider adds
    tomorrow stops the ingest instead of vanishing from it.
    """
    try:
        identifier = int(provider_id)
    except (TypeError, ValueError):
        raise UnknownTeam(f'Unreadable provider team id {provider_id!r}') \
            from None
    if identifier in FRANCHISE_CROSSWALK:
        team_id = FRANCHISE_CROSSWALK[identifier]
        return {'kind': FRANCHISE, 'team_key': espn_team_key(team_id),
                'team_id': team_id, 'provider_team_id': identifier}
    if identifier in DEFUNCT_CLUBS:
        location, nickname, abbreviation = DEFUNCT_CLUBS[identifier]
        return {'kind': DEFUNCT, 'team_key': historical_team_key(identifier),
                'team_id': identifier, 'provider_team_id': identifier,
                'location': location, 'nickname': nickname,
                'abbreviation': abbreviation,
                'name': f'{location} {nickname}'}
    raise UnknownTeam(
        f'Provider team id {identifier} is in neither the franchise '
        'crosswalk nor the defunct list. A club nobody has ruled on is a '
        'thing to look at, not a row to drop: add it to '
        'src/nba/historical_identity.py.')


def unresolved(provider_ids) -> list[int]:
    """Every id of these that nothing has ruled on, in order."""
    missing = []
    for provider_id in provider_ids:
        try:
            resolve(provider_id)
        except UnknownTeam:
            missing.append(provider_id)
    return sorted(set(missing), key=str)


def defunct_team_rows(rows: list[dict]) -> list[dict]:
    """`team` rows for the clubs that folded, from the games they played.

    `first_season` and `last_season` come from the games themselves rather
    than from a list, so a club's span cannot disagree with its record.
    """
    spans: dict[int, dict] = {}
    for row in rows:
        for side in ('home', 'away'):
            provider_id = int(row[f'{side}_provider_team_id'])
            if provider_id not in DEFUNCT_CLUBS:
                continue
            season = int(row['season'])
            found = spans.setdefault(provider_id, {'first': season,
                                                   'last': season})
            found['first'] = min(found['first'], season)
            found['last'] = max(found['last'], season)
    teams = []
    for provider_id, span in sorted(spans.items()):
        club = resolve(provider_id)
        teams.append({
            'team_key': club['team_key'],
            'team_id': club['team_id'],
            'abbreviation': club['abbreviation'],
            'location': club['location'],
            'nickname': club['nickname'],
            'name': club['name'],
            # No conference: the BAA and the early NBA had divisions that do
            # not map onto today's two conferences, and inventing one would
            # put the Sheboygan Redskins in the East.
            'conference': None,
            'first_season': span['first'],
            'last_season': span['last'],
        })
    return teams


def crosswalk_problems() -> list[str]:
    """Faults in the crosswalk itself, for a test and for the ingest.

    Checked rather than assumed, because a typo here silently merges two
    franchises' histories and nothing downstream would look wrong.
    """
    problems = []
    seen: dict[int, list[int]] = {}
    for provider_id, team_id in FRANCHISE_CROSSWALK.items():
        seen.setdefault(team_id, []).append(provider_id)
    for team_id, providers in sorted(seen.items()):
        if len(providers) > 1:
            problems.append(
                f'our team {team_id} is claimed by more than one provider '
                f'club: {sorted(providers)}')
    for team_id in sorted(FRANCHISE_CROSSWALK.values()):
        if not 1 <= team_id <= 30:
            problems.append(f'{team_id} is not one of our thirty team ids')
    overlap = set(FRANCHISE_CROSSWALK) & set(DEFUNCT_CLUBS)
    if overlap:
        problems.append(
            f'these ids are both a franchise and defunct: {sorted(overlap)}')
    codes = [code for _, _, code in DEFUNCT_CLUBS.values()]
    if len(set(codes)) != len(codes):
        problems.append('two defunct clubs share an abbreviation')
    return problems
