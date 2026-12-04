"""The crosswalk: which franchise of ours played a historical game.

The crosswalk is a written-down table, so the tests that matter are the
ones that would catch a typo in it — a franchise claimed twice, an id
outside our thirty, a club nobody ruled on — and the two name collisions
that are the reason it is written down rather than matched by name.
"""

import pytest

from src.nba import historical_identity as hid


def test_the_crosswalk_has_no_faults():
    """A typo here silently merges two franchises' histories and nothing
    downstream would look wrong."""
    assert hid.crosswalk_problems() == []


def test_every_franchise_maps_to_one_of_our_thirty():
    assert len(hid.FRANCHISE_CROSSWALK) == 29
    assert all(1 <= team_id <= 30
               for team_id in hid.FRANCHISE_CROSSWALK.values())


def test_no_two_provider_clubs_claim_the_same_franchise():
    mapped = list(hid.FRANCHISE_CROSSWALK.values())
    assert len(set(mapped)) == len(mapped)


def test_exactly_one_of_our_thirty_has_no_pre_2002_history():
    """Which one depends on the Charlotte ruling, and only one can be left
    out either way: 3 and 30 are the two claimants and the crosswalk gives
    the games to one of them."""
    missing = set(range(1, 31)) - set(hid.FRANCHISE_CROSSWALK.values())
    # Parenthesised deliberately: `assert a == b if c else d` asserts the
    # truthiness of `d` on the other branch, which is a test that cannot
    # fail. This repository has shipped that mistake before.
    assert missing == ({3} if hid.CHARLOTTE_BEFORE_2002 == 30 else {30})


def test_the_two_baltimore_bullets_are_different_clubs():
    """The reason the crosswalk is a table and not a name match.

    One folded in 1954; the other is the Washington Wizards today. Joining
    on the name would merge them.
    """
    folded = hid.resolve(1610610024)
    wizards = hid.resolve(1610612764)
    assert folded['kind'] == hid.DEFUNCT
    assert folded['name'] == 'Baltimore Bullets'
    assert wizards['kind'] == hid.FRANCHISE
    assert wizards['team_id'] == 27
    assert folded['team_key'] != wizards['team_key']


def test_the_two_denver_nuggets_are_different_clubs():
    folded = hid.resolve(1610610027)
    modern = hid.resolve(1610612743)
    assert folded['kind'] == hid.DEFUNCT
    assert modern['team_id'] == 7
    assert folded['team_key'] != modern['team_key']


def test_the_charlotte_games_follow_the_nbas_own_attribution():
    """The one judgement call, pinned so a change to it is deliberate.

    Provider club 1610612766 holds the 1988-2002 Charlotte games. Austin
    ruled on 2026-12-03 that they go where the NBA credits them: today's
    Charlotte Hornets, our team 30, and not the Pelicans who played them.
    """
    assert hid.CHARLOTTE_BEFORE_2002 == 30
    assert hid.resolve(1610612766)['team_id'] == 30
    assert hid.resolve(1610612766)['team_key'] == 'nba:espn:team:30'


def test_the_pelicans_carry_no_charlotte_history_under_that_ruling():
    """The cost of the ruling, stated rather than left to be noticed: the
    club that played those games keeps none of them here."""
    assert 3 not in hid.FRANCHISE_CROSSWALK.values()


def test_a_franchise_resolves_to_our_espn_namespace():
    hawks = hid.resolve(1610612737)
    assert hawks == {'kind': hid.FRANCHISE, 'team_key': 'nba:espn:team:1',
                     'team_id': 1, 'provider_team_id': 1610612737}


def test_a_folded_club_is_keyed_in_the_providers_namespace():
    """It has no ESPN id, and the key says so rather than implying one."""
    stags = hid.resolve(1610610025)
    assert stags['team_key'] == 'nba:nba:team:1610610025'
    assert stags['team_id'] == 1610610025
    assert stags['name'] == 'Chicago Stags'
    assert stags['abbreviation'] == 'CHS'
    assert stags['location'] == 'Chicago'
    assert stags['nickname'] == 'Stags'


def test_there_are_fifteen_folded_clubs_with_distinct_codes():
    assert len(hid.DEFUNCT_CLUBS) == 15
    codes = [code for _, _, code in hid.DEFUNCT_CLUBS.values()]
    assert len(set(codes)) == 15


def test_a_club_nobody_ruled_on_is_refused_not_dropped():
    with pytest.raises(hid.UnknownTeam) as raised:
        hid.resolve(1610612999)
    message = str(raised.value)
    assert 'neither the franchise crosswalk nor the defunct list' in message
    assert 'historical_identity.py' in message


@pytest.mark.parametrize('bad', [None, '', 'ATL', object()])
def test_an_unreadable_id_is_refused(bad):
    with pytest.raises(hid.UnknownTeam):
        hid.resolve(bad)


def test_a_string_id_resolves_the_same_as_an_integer():
    assert hid.resolve('1610612738') == hid.resolve(1610612738)


def test_unresolved_lists_only_what_is_unruled():
    found = hid.unresolved([1610612738, 1610612999, 1610610025, 1610613000,
                            1610612999])
    assert found == [1610612999, 1610613000]


def test_a_folded_clubs_span_comes_from_the_games_not_from_a_list():
    rows = [
        {'season': 1948, 'home_provider_team_id': 1610610024,
         'away_provider_team_id': 1610612738},
        {'season': 1954, 'home_provider_team_id': 1610612738,
         'away_provider_team_id': 1610610024},
        {'season': 1950, 'home_provider_team_id': 1610610024,
         'away_provider_team_id': 1610612738},
    ]
    teams = hid.defunct_team_rows(rows)
    assert len(teams) == 1
    assert teams[0]['first_season'] == 1948
    assert teams[0]['last_season'] == 1954
    assert teams[0]['name'] == 'Baltimore Bullets'
    # No conference: the early divisions do not map onto today's two, and
    # inventing one would put the Sheboygan Redskins in the East.
    assert teams[0]['conference'] is None


def test_a_franchise_is_not_given_a_defunct_team_row():
    rows = [{'season': 1950, 'home_provider_team_id': 1610612738,
             'away_provider_team_id': 1610612752}]
    assert hid.defunct_team_rows(rows) == []


def test_crosswalk_problems_catches_a_duplicated_franchise(monkeypatch):
    """The check has to fail when the crosswalk is broken, or it says
    nothing when it passes."""
    broken = dict(hid.FRANCHISE_CROSSWALK)
    broken[1610612738] = 1          # Celtics onto Atlanta, which is taken
    monkeypatch.setattr(hid, 'FRANCHISE_CROSSWALK', broken)
    problems = hid.crosswalk_problems()
    assert any('claimed by more than one provider club' in p
               for p in problems)


def test_crosswalk_problems_catches_an_id_outside_our_thirty(monkeypatch):
    broken = dict(hid.FRANCHISE_CROSSWALK)
    broken[1610612738] = 31
    monkeypatch.setattr(hid, 'FRANCHISE_CROSSWALK', broken)
    assert any('not one of our thirty' in p
               for p in hid.crosswalk_problems())


def test_crosswalk_problems_catches_a_club_listed_twice(monkeypatch):
    broken = dict(hid.FRANCHISE_CROSSWALK)
    broken[1610610025] = 2          # the Stags, which are in the defunct list
    monkeypatch.setattr(hid, 'FRANCHISE_CROSSWALK', broken)
    assert any('both a franchise and defunct' in p
               for p in hid.crosswalk_problems())
