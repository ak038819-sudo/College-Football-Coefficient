"""The derivation behind ui/club_brand_colors.js.

The JavaScript guard (tests/club_brand_colors.test.cjs) holds the generated
table to its shape. These hold the choices that produced it, which the table
cannot show: that a club keeps its OWN saturation rather than a generated one,
that the lightness is clamped only at the ends, that a DECLARED color takes no
upper brightness cap while a logo PIXEL does, that the artwork is consulted
only when the export declares nothing usable, and that a club with no color is
left out rather than given one.
"""
from __future__ import annotations

import colorsys
import importlib.util
from pathlib import Path

import pytest
from PIL import Image

SPEC = importlib.util.spec_from_file_location(
    "generate_club_brand_colors", Path("src/generate_club_brand_colors.py"))
gen = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(gen)


def light_and_sat(hex_color: str) -> tuple[float, float]:
    channels = [int(hex_color[index:index + 2], 16) / 255 for index in (1, 3, 5)]
    hue, lightness, saturation = colorsys.rgb_to_hls(*channels)
    return lightness, saturation


def solid(color, size=(12, 12)) -> Image.Image:
    return Image.new("RGBA", size, color)


def test_the_band_is_the_one_the_hand_set_colors_sit_in():
    # LITERAL numbers. Against the module's own constants the assertion is
    # vacuous, and the band is the decision: Utah #CC0000 is at 0.400, Texas
    # #BF5700 at 0.375 and BYU #0057B8 at 0.361.
    assert (gen.MIN_LIGHTNESS, gen.MAX_LIGHTNESS) == (.28, .46)
    assert gen.MIN_OUTPUT_SATURATION == .45


def test_a_club_in_the_band_passes_through_untouched():
    # Kansas files #0051ba, and the point of this whole file is that a reader
    # sees Kansas blue, not a shade this script invented.
    assert gen.readable_color(*gen.read_hex("0051ba")) == "#0051ba"
    assert gen.readable_color(*gen.read_hex("ff6500")) != "#ff6500", \
        "Syracuse's orange is at lightness 0.5 and must come down into the band"


def test_a_color_too_dark_or_too_light_is_brought_into_the_band():
    for source in ("041e42", "0b0f2e", "fcd116", "fdf24a"):
        lightness, _ = light_and_sat(gen.readable_color(*gen.read_hex(source)))
        assert .275 <= lightness <= .465, source + " stayed outside the band"


def test_a_muted_color_is_lifted_to_the_saturation_floor():
    # A club color that washed out does not read as a color at 13%. The
    # declared colors clear the input floor of 0.27 by definition; artwork
    # can land just above it.
    source = gen.read_hex("7a6a55")
    assert source is not None and source[1] < gen.MIN_OUTPUT_SATURATION
    _lightness, saturation = light_and_sat(gen.readable_color(*source))
    assert saturation >= .44


def test_the_hue_is_never_moved():
    for source in ("0051ba", "041e42", "fcd116", "18453b", "ff8200"):
        before = gen.read_hex(source)[0]
        after = colorsys.rgb_to_hsv(
            *[int(gen.readable_color(*gen.read_hex(source))[i:i + 2], 16) / 255
              for i in (1, 3, 5)])[0]
        assert after == pytest.approx(before, abs=.01), source + " changed hue"


def test_a_declared_color_keeps_its_hue_however_bright_it_is():
    # Tennessee files #ff8200 and Iowa #fcd116. Both sit above the cap a logo
    # PIXEL needs, and capping them threw away the only color those clubs have.
    assert gen.read_hex("ff8200")[0] == pytest.approx(
        colorsys.rgb_to_hsv(1, .51, 0)[0], abs=.01)
    assert gen.read_hex("#fcd116") is not None
    # Houston's #03202f is nearly black and still carries a usable hue.
    assert gen.read_hex("03202f") is not None


@pytest.mark.parametrize("value", [
    None, 1, "", "abc", "zzzzzz", "000000", "ffffff", "a3a19e", "dddddd",
])
def test_a_color_with_no_hue_is_refused(value):
    assert gen.read_hex(value) is None


def test_the_artwork_vote_ignores_the_paper_and_the_bright_accent():
    """A mark is mostly surround, and its accent covers more than its primary.

    The surround goes out on saturation. The accent is what the brightness cap
    is for: lifting it to 1.0 sent the Vikings, the Lakers and the Chargers
    gold and the Knicks orange, every one of them away from the color the club
    leads with.
    """
    art = solid((252, 252, 250, 255), (40, 40))
    for x in range(30):           # the accent: a bright gold, over more of it
        art.putpixel((x, 0), (255, 221, 0, 255))
    for x in range(12):           # the primary: a dark navy, over less
        art.putpixel((x, 1), (20, 40, 110, 255))
    found = gen.read_artwork(art)
    assert found is not None
    assert found[0] == pytest.approx(colorsys.rgb_to_hsv(.08, .16, .43)[0], abs=.03), \
        "the navy must win: the paper does not vote and the accent is capped"


def test_the_artwork_keeps_the_clubs_own_saturation_and_value():
    """The club's color, not one this script invented at a fixed saturation.

    The first cut emitted every club at saturation 0.48 and lightness 0.22,
    and the whole table came out 36 shades of the same wash: the Cardinals,
    the Packers and the Celtics were all the same depth of nothing.
    """
    art = solid((255, 255, 255, 255), (30, 30))
    muted = (153, 69, 69, 255)          # hue 0, saturation 0.549, value 0.600
    for x in range(20):
        art.putpixel((x, 0), muted)
    for x in range(3):                  # same bucket, deeper: the median holds
        art.putpixel((x, 1), (90, 20, 20, 255))
    found = gen.read_artwork(art)
    assert found is not None
    hue, saturation, value = found
    assert hue == pytest.approx(0.0, abs=.02)
    assert saturation == pytest.approx(.549, abs=.02), (
        "the club's own saturation must travel, not a constant")
    assert value == pytest.approx(.600, abs=.02)
    # And it reaches the color. Its lightness, 0.435, is inside the band, so
    # only the saturation floor touches it: this red's HLS saturation is 0.29.
    assert gen.readable_color(*found) == "#a13d3d"


def test_a_transparent_pixel_does_not_vote():
    art = solid((0, 0, 0, 0), (20, 20))
    art.putpixel((0, 0), (20, 120, 220, 10))   # blue, but all but invisible
    assert gen.read_artwork(art) is None


def test_a_mark_with_no_color_in_it_yields_nothing():
    assert gen.read_artwork(solid((17, 17, 17, 255))) is None
    assert gen.read_artwork(solid((190, 190, 190, 255))) is None


def test_a_declared_color_is_preferred_to_the_artwork():
    teams = {"club": {"colors": ["0051ba", "e8000d"], "logo": 7}}
    art = {"club": {"light": None}}
    colors = gen.league_colors(teams, art, None)
    assert colors == {"club": gen.readable_color(*gen.read_hex("0051ba"))}


def test_the_second_declared_color_is_tried_before_the_artwork(tmp_path):
    (tmp_path / "7.png").write_bytes(b"")
    teams = {"club": {"colors": ["000000", "fcd116"], "logo": 7}}
    colors = gen.league_colors(teams, None, tmp_path)
    assert colors == {"club": gen.readable_color(*gen.read_hex("fcd116"))}


def test_the_artwork_answers_when_both_declared_colors_are_achromatic(tmp_path):
    # Oklahoma State is filed as black and grey and is plainly orange.
    art = solid((255, 255, 255, 255), (30, 30))
    for x in range(10):
        art.putpixel((x, 0), (204, 102, 0, 255))
    art.convert("RGB").save(tmp_path / "9.png")
    teams = {"club": {"colors": ["000000", "dddddd"], "logo": 9}}
    colors = gen.league_colors(teams, None, tmp_path)
    assert "club" in colors
    lightness, _ = light_and_sat(colors["club"])
    assert .275 <= lightness <= .465
    assert gen.read_hex(colors["club"].lstrip("#"))[0] == pytest.approx(
        colorsys.rgb_to_hsv(1, .4, 0)[0], abs=.04)


def test_a_club_with_nothing_chromatic_is_left_out(tmp_path):
    teams = {"club": {"colors": ["000000", None], "logo": 4}}
    assert gen.league_colors(teams, None, tmp_path) == {}


def test_an_override_wins_over_both_the_export_and_the_artwork(monkeypatch):
    monkeypatch.setitem(gen.HUE_OVERRIDES, "club", "#241773")
    teams = {"club": {"colors": ["fcd116", "0051ba"], "logo": 1}}
    colors = gen.league_colors(teams, None, None)
    assert colors == {"club": gen.readable_color(*gen.read_hex("241773"))}


def test_the_three_overrides_are_clubs_the_exports_name():
    for league, teams_path, _assets, _dir in gen.LEAGUES:
        for key in list(gen.HUE_OVERRIDES):
            if key.startswith(league + ":"):
                assert key in gen.read_window_json(teams_path), (
                    f"{key} is not a club in {league}; an override on a key "
                    "no page asks for does nothing and shows no error")
