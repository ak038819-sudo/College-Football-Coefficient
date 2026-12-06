"""The fifty seasons that get one grade each, and who they belong to.

`src/nba/bpm_impact.py` holds the model: Basketball Reference's Box
Plus/Minus, rescaled onto the measured scale by the coefficients in
`config/nba_bpm_impact.json`. This module is what puts it in the database
-- which means it has to answer two questions the model does not.

**WHOSE SEASON IS IT.** Our people layer is ESPN's and begins in 2001-02,
so a man who retired in 1998 does not exist in `person` at all. He is
given an identity of his own here, keyed on the source's own player id
and NEGATED, so that `nba:bref:player:-4219` can never collide with an
ESPN athlete id however the two providers number their players.

A man whose career CROSSES the boundary is the harder half, and getting
him wrong is the one error in this module that raises nothing. Kobe
Bryant played from 1996-97, and if his five seasons before our archive
were filed under a historical identity his rating would restart in
2001-02 -- which is the exact thing this layer exists to stop. So a
source career whose last season is close to our first is joined to one of
ours BY NAME, and only where the name resolves to exactly one man on each
side. A name that resolves to two is never merged on a guess: the season
keeps its own historical identity and the career goes into
`player_season_impact_review` to be looked at, because a wrong merge
welds two men into one curve and nothing in the replay would notice.

**HOW MUCH THE SEASON WEIGHS.** The replay's half-life is measured in
POSSESSIONS, and the archive carries minutes. The two are converted by a
rate measured in the same run, on our own measured grades: total
possessions of exposure over total minutes played, which comes out near
two possessions a minute. A full season is then about 4,900 possessions,
so one season replaces about four fifths of a career's history -- which
is the responsiveness a season-granularity rating should have.

**THE CONVERSION IS A MODERN RATE APPLIED TO AN OLD GAME, and that is a
known error.** The league played at about 107 possessions a game in
1973-74 and about 92 in 1998-99, against roughly 100 today, and nothing
reachable from here carries a team possession count before 2001-02. So an
early season's exposure is understated by up to about a seventh and a
late-1990s season overstated by about a tenth. It moves how fast history
is forgotten and NOT the grades themselves, every season is converted by
the same rate so their ranking is untouched, and the rate is published in
the model config rather than buried.
"""

import argparse
import json
import sys
from collections import defaultdict
from datetime import datetime, timezone

from . import bpm_impact
from .awards import strict_name
from .store import connect, record_snapshot

# A historical man's identity. The provider segment is `bref` and not
# `espn`, so that a key says which archive the man came from, and the id
# is NEGATIVE so that the two numbering schemes cannot meet.
HISTORICAL_PROVIDER = 'bref'
RESOLVED_HISTORICAL = 'historical'
RESOLVED_BY_NAME = 'espn-name'

# The window a career may be joined across. A source career must still be
# running this late, and one of ours must start this early, before a name
# match is allowed to make them one man. Both are deliberately narrow: a
# name shared by a 1970s player and a 2010s player is two men, and the
# only careers in doubt are the ones that touch the boundary.
JOIN_FROM = 2000
JOIN_THROUGH = 2004

MEASURED = 'espn-net-points'

# What the two sides of a doubtful name are called in the review table.
AMBIGUOUS_OURS = 'two of ours share this name'
AMBIGUOUS_SOURCE = 'two source careers share this name'


class SeasonImpactError(Exception):
    pass


def person_key(player_id):
    """`nba:bref:player:-4219` for the source's player 4219.

    Raises on anything that is not a positive integer: a key minted from a
    doubtful id is worse than no key, because it is a man.
    """
    text = str(player_id).strip()
    try:
        value = int(text)
    except ValueError as error:
        raise SeasonImpactError(
            f'Unreadable source player id {player_id!r}') from error
    if value <= 0:
        raise SeasonImpactError(
            f'Source player id {player_id!r} is not positive, and a '
            'historical key is the negation of a positive id')
    return f'nba:{HISTORICAL_PROVIDER}:player:{-value}'


def careers(entries):
    """The source's qualified seasons gathered into one record a player."""
    held = {}
    for entry in entries:
        found = held.get(entry['player_id'])
        if found is None:
            found = held[entry['player_id']] = {
                'player_id': entry['player_id'],
                'name': entry['player'],
                'seasons': [],
            }
        found['seasons'].append(entry)
    for found in held.values():
        found['seasons'].sort(key=lambda one: one['season'])
        found['first_season'] = found['seasons'][0]['season']
        found['last_season'] = found['seasons'][-1]['season']
        # The LAST spelling the source prints, which is the one a man who
        # changed his name is known by.
        found['name'] = found['seasons'][-1]['player']
    return [held[key] for key in sorted(held, key=lambda one: int(one))]


def our_people(connection, *, through=JOIN_THROUGH):
    """Our own players whose careers could touch the boundary, by name.

    Only the ones who could: a man who first appears in 2015 cannot be a
    1990s player however his name is spelt, and leaving him out of the
    index means his name cannot make a 1990s career ambiguous either.
    """
    index = defaultdict(list)
    rows = connection.execute(
        'SELECT person_key, full_name, first_season, last_season '
        'FROM person WHERE first_season IS NOT NULL AND first_season <= ?',
        (int(through),))
    for row in rows:
        index[strict_name(row['full_name'])].append({
            'person_key': row['person_key'],
            'full_name': row['full_name'],
            'first_season': row['first_season'],
            'last_season': row['last_season'],
        })
    return index


def crosswalk(found, index, *, join_from=JOIN_FROM):
    """Decide who each source career is: one of ours, or his own man.

    Returns `(resolved, review)`. `resolved` maps a source player id to
    `(person_key, resolved_by)`; every career gets one, because a career
    nobody can place is still a career and belongs under its own identity
    rather than being dropped. `review` lists the ones placed under their
    own identity only because a name was ambiguous.
    """
    by_name = defaultdict(list)
    for career in found:
        if career['last_season'] >= join_from:
            by_name[strict_name(career['name'])].append(career)
    resolved, review = {}, []
    for career in found:
        key = strict_name(career['name'])
        mine = person_key(career['player_id'])
        if career['last_season'] < join_from:
            resolved[career['player_id']] = (mine, RESOLVED_HISTORICAL)
            continue
        ours = index.get(key) or []
        if not ours:
            resolved[career['player_id']] = (mine, RESOLVED_HISTORICAL)
            continue
        if len(ours) > 1:
            resolved[career['player_id']] = (mine, RESOLVED_HISTORICAL)
            review.append(_review(career, AMBIGUOUS_OURS,
                                  [one['person_key'] for one in ours]))
            continue
        rivals = by_name[key]
        if len(rivals) > 1:
            resolved[career['player_id']] = (mine, RESOLVED_HISTORICAL)
            review.append(_review(
                career, AMBIGUOUS_SOURCE,
                [one['player_id'] for one in rivals]))
            continue
        resolved[career['player_id']] = (ours[0]['person_key'],
                                         RESOLVED_BY_NAME)
    return resolved, review


def _review(career, reason, candidates):
    return {
        'source_player_id': career['player_id'],
        'source_name': career['name'],
        'first_season': career['first_season'],
        'last_season': career['last_season'],
        'reason': reason,
        'candidates': ','.join(str(one) for one in sorted(candidates)),
    }


def possessions_per_minute(connection, *, evidence=MEASURED):
    """Possessions of exposure a minute, measured on our graded games.

    None where nothing is stored to measure it on, which is a refusal and
    not a default: an exposure invented from a guessed rate would set the
    replay's forgetting rate for fifty years.
    """
    row = connection.execute(
        'SELECT SUM((COALESCE(offense_team_possessions, 0) '
        '          + COALESCE(defense_team_possessions, 0)) / 2.0), '
        '       SUM(COALESCE(seconds_played, 0)) '
        'FROM player_net_points '
        'WHERE evidence = ? AND played = 1 '
        '  AND offense_team_possessions IS NOT NULL '
        '  AND defense_team_possessions IS NOT NULL '
        '  AND seconds_played IS NOT NULL', (evidence,)).fetchone()
    exposure, seconds = row[0], row[1]
    if not exposure or not seconds:
        return None
    return float(exposure) / (float(seconds) / 60.0)


def historical_people(found, resolved):
    """The `person` rows the careers under their own identity need.

    Name, and the span the SOURCE carries, and nothing else: there is no
    height, no draft and no birthplace in this archive, and a page showing
    an invented one would be worse than a page showing none.
    """
    people = []
    for career in found:
        key, how = resolved[career['player_id']]
        if how != RESOLVED_HISTORICAL:
            continue
        athlete_id = int(str(key).rsplit(':', 1)[-1])
        people.append({
            'person_key': key,
            'athlete_id': athlete_id,
            'full_name': career['name'],
            'display_name': career['name'],
            'first_season': career['first_season'],
            'last_season': career['last_season'],
        })
    return people


def grades(found, resolved, config, rate):
    """One row a player-season, ready for `player_season_impact`."""
    rows = []
    for career in found:
        key, how = resolved[career['player_id']]
        for entry in career['seasons']:
            graded = bpm_impact.grade(entry, config)
            if graded is None:
                continue
            rows.append({
                'person_key': key,
                'season': entry['season'],
                'source_player_id': str(entry['player_id']),
                'source_name': entry['player'],
                'source_team': entry['team'],
                'games': entry['games'],
                'minutes': entry['minutes'],
                'offense_grade': graded['offense'],
                'defense_grade': graded['defense'],
                'source_offense': entry['obpm'],
                'source_defense': entry['dbpm'],
                'exposure': entry['minutes'] * rate,
                'resolved_by': how,
                'evidence': bpm_impact.ESTIMATED_FROM_BPM,
            })
    rows.sort(key=lambda one: (one['season'], one['person_key']))
    return rows


IMPACT_COLUMNS = ('person_key', 'season', 'source_player_id', 'source_name',
                  'source_team', 'games', 'minutes', 'offense_grade',
                  'defense_grade', 'source_offense', 'source_defense',
                  'exposure', 'resolved_by', 'evidence')
REVIEW_COLUMNS = ('source_player_id', 'source_name', 'first_season',
                  'last_season', 'reason', 'candidates')
PERSON_COLUMNS = ('person_key', 'athlete_id', 'full_name', 'display_name',
                  'first_season', 'last_season')


def store(connection, people, rows, review, *, snapshot_id=None):
    """Replace the whole season-level layer. A rebuild is the normal path.

    The historical people are UPSERTED and never deleted: a `player_rating`
    row points at one, and a person removed from under a rating would take
    the foreign key with it. A man the source stopped carrying keeps his
    row and loses his grades, which is what the evidence actually says.
    """
    if people:
        names = ', '.join(PERSON_COLUMNS + ('snapshot_id',))
        marks = ', '.join('?' * (len(PERSON_COLUMNS) + 1))
        updates = ', '.join(f'{column} = excluded.{column}'
                            for column in PERSON_COLUMNS
                            if column != 'person_key')
        connection.executemany(
            f'INSERT INTO person ({names}) VALUES ({marks}) '
            f'ON CONFLICT(person_key) DO UPDATE SET {updates}, '
            'snapshot_id = excluded.snapshot_id',
            [tuple(one[column] for column in PERSON_COLUMNS)
             + (snapshot_id,) for one in people])
    connection.execute('DELETE FROM player_season_impact')
    connection.execute('DELETE FROM player_season_impact_review')
    for table, columns, written in (
            ('player_season_impact', IMPACT_COLUMNS, rows),
            ('player_season_impact_review', REVIEW_COLUMNS, review)):
        if not written:
            continue
        names = ', '.join(columns + ('snapshot_id',))
        marks = ', '.join('?' * (len(columns) + 1))
        connection.executemany(
            f'INSERT INTO {table} ({names}) VALUES ({marks})',
            [tuple(one[column] for column in columns) + (snapshot_id,)
             for one in written])
    connection.commit()
    return dict(people=len(people), seasons=len(rows), review=len(review))


def season_rows(connection, season):
    """One season's stored grades, in the replay's own order.

    By person key, because a season has no order inside it: the whole
    season is one step and the steps do not interact.
    """
    names = ', '.join(IMPACT_COLUMNS)
    rows = connection.execute(
        f'SELECT {names} FROM player_season_impact WHERE season = ? '
        'ORDER BY person_key', (int(season),))
    return [dict(zip(IMPACT_COLUMNS, row)) for row in rows]


def seasons_present(connection):
    rows = connection.execute(
        'SELECT DISTINCT season FROM player_season_impact ORDER BY season')
    return [int(one[0]) for one in rows]


def build(connection, *, archive=None, config=None, now=None, rate=None):
    """Read the archive, place every career, and store the layer."""
    settings = config if config is not None else bpm_impact.load()
    entries = bpm_impact.qualified(bpm_impact.read_archive(archive))
    if not entries:
        raise SeasonImpactError(
            'The archive carries no season over the minutes floor')
    measured = rate if rate is not None else possessions_per_minute(
        connection)
    if not measured or measured <= 0:
        raise SeasonImpactError(
            'No measured grades to convert minutes into possessions; run '
            'the net points import before this')
    found = careers(entries)
    resolved, review = crosswalk(found, our_people(connection))
    people = historical_people(found, resolved)
    rows = grades(found, resolved, settings, measured)
    stamp = (now or datetime.now(timezone.utc)).isoformat()
    snapshot_id = record_snapshot(
        connection, 'player_season_impact', stamp,
        source=str(archive or bpm_impact.DEFAULT_ARCHIVE),
        source_revision=bpm_impact.ESTIMATED_FROM_BPM,
        rows_seen=len(rows),
        notes=json.dumps({'possessions_per_minute': measured,
                          'model': settings.get('model')}, sort_keys=True))
    counts = store(connection, people, rows, review, snapshot_id=snapshot_id)
    joined = sum(1 for one in rows
                 if one['resolved_by'] == RESOLVED_BY_NAME)
    return dict(possessions_per_minute=measured,
                careers=len(found),
                joined_to_ours=len({one['person_key'] for one in rows
                                    if one['resolved_by']
                                    == RESOLVED_BY_NAME}),
                joined_seasons=joined,
                first_season=min(one['season'] for one in rows),
                last_season=max(one['season'] for one in rows),
                **counts)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--db', default=None)
    parser.add_argument('--archive', default=None)
    parser.add_argument('--config', default=None)
    args = parser.parse_args(argv)
    config = bpm_impact.load(args.config)
    connection = connect(args.db)
    try:
        report = build(connection, archive=args.archive, config=config)
    finally:
        connection.close()
    print('%d player-seasons graded over %d-%d for %d careers'
          % (report['seasons'], report['first_season'],
             report['last_season'], report['careers']))
    print('%d of them carried onto a player of our own; %d historical '
          'people created' % (report['joined_seasons'], report['people']))
    print('%.4f possessions a minute, measured on our own graded games'
          % report['possessions_per_minute'])
    if report['review']:
        print('%d careers need a look: an ambiguous name is never merged'
              % report['review'])
    return 0


if __name__ == '__main__':
    sys.exit(main())
