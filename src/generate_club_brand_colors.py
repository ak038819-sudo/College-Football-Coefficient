#!/usr/bin/env python3
"""Derive dark, readable club colors for the NFL, NBA and NCAAM team pages.

Football has carried a per-school color since `generate_team_brand_colors.py`:
the hue of the school's logo artwork, re-emitted at a fixed dark lightness so
it reads against either theme. The other three leagues carried none, so their
heroes in `ui/team_page.css` all drew the neutral tint.

This writes the same quantity for the other three, from whichever source each
league actually has:

  * NCAAM -- the CBBD export DECLARES two colors per club
    (`ui/data/ncaambb/teams.js`), so take the first chromatic one. 340 of the
    369 clubs with artwork resolve that way.
  * NFL and NBA -- nothing in either export carries a color, so read the hue
    off the banked logo artwork, as football does.
  * NCAAM clubs whose declared colors are both achromatic (Oklahoma State is
    filed as black and grey) fall back to their artwork too.

The club's own hue AND saturation travel; only the LIGHTNESS is clamped, into
the band the three colors on this site that were checked by hand already sit
in -- Utah #CC0000 at 0.40, Texas #BF5700 at 0.375, BYU #0057B8 at 0.361. The
band is what keeps the hero readable at both ends: a navy at lightness 0.08
washed into the hero at 13% is indistinguishable from grey, which is what the
first cut of this looked like, and a highlighter yellow at 0.56 leaves nothing
for the ink to sit on.

A club with no chromatic source gets NO entry, and the page then keeps the
sheet's neutral tint. The Raiders, the Nets and the Spurs are silver-and-black
by design; inventing a hue for them would be worse than the neutral.

Run from the repository root after changing an export or the banked artwork:
    python3 src/generate_club_brand_colors.py
"""
from __future__ import annotations

import base64
import colorsys
import io
import json
from collections import Counter
from pathlib import Path
from typing import Optional

from PIL import Image

OUTPUT = Path("ui/club_brand_colors.js")

# The lightness band, and the saturation a color is lifted to if it is below
# it. Measured against the three colors on this site that were set by hand:
# Utah 0.400, Texas 0.375, BYU 0.361, all at saturation 1.0. The 339 colors
# the NCAAM export declares have a median lightness of 0.306 and a median
# saturation of 0.978, so most clubs pass through untouched.
MIN_LIGHTNESS = .28
MAX_LIGHTNESS = .46
MIN_OUTPUT_SATURATION = .45

# THE PIXEL CAP IS NOT ABOUT WHITE. White is already out on the saturation
# floor; what `MAX_PIXEL_VALUE` holds back is a club's bright ACCENT, which
# covers more of a mark than its darker primary does. Measured by lifting the
# cap to 1.0 over all three leagues: the Vikings, the Lakers and the Chargers
# all went gold, and the Knicks orange. It is about the ACCENT only, and says
# nothing about a mid-tone that is no club colour at all -- a mascot's skin --
# which is why Minnesota still needs an override below.
#
# A DECLARED color takes no such cap, because there a bright gold may be the
# only color the club has -- Iowa files black and #fcd116, Tennessee #ff8200
# and a grey -- and the hue is then the thing being read, not a vote.
MIN_SATURATION = .27
MIN_VALUE = .16
MAX_PIXEL_VALUE = .94
MIN_ALPHA = 160

# Clubs whose artwork votes for a secondary color. The value is the club's own
# primary, read exactly as a declared color is.
HUE_OVERRIDES = {
    # Gold wins the pixel vote over the colour these clubs lead with.
    "nfl:nflverse:franchise:BAL": "#241773",
    "nba:espn:team:5": "#860038",   # Cleveland, wine before gold
    # Almost all of this mark is at value .18, under the pixel floor, so
    # nothing passes and the club would have no colour at all.
    "nfl:nflverse:franchise:HOU": "#03202f",
    # A MARK IS NOT ONLY ITS CLUB'S COLOURS. The Viking's SKIN wins Minnesota's
    # vote and the club came out orange (Codex caught it on PR #293), and the
    # blue hypocycloid in the Steelers' logo beats the gold ones because there
    # is more of it than of any single other colour.
    "nfl:nflverse:franchise:MIN": "#4f2683",
    "nfl:nflverse:franchise:PIT": "#ffb612",
    # Secondary beats primary: the Jaguars' gold over their teal, and the
    # lighter green of the Packers' G over the dark green around it.
    "nfl:nflverse:franchise:JAX": "#006778",
    "nfl:nflverse:franchise:GB": "#203731",
}

LEAGUES = (
    ("nfl", Path("ui/data/nfl/teams.js"), Path("ui/nfl_logo_assets.json"), None),
    ("nba", Path("ui/data/nba/teams.js"), Path("ui/nba_logo_assets.json"), None),
    ("ncaambb", Path("ui/data/ncaambb/teams.js"), None, Path("ui/assets/ncaambb")),
)


def read_window_json(path: Path) -> dict:
    """Read a `window.X = {...};` export file as JSON."""
    text = path.read_text(encoding="utf-8")
    return json.loads(text[text.index("=") + 1:].rstrip().rstrip(";"))


def readable_color(hue: float, saturation: float, value: float) -> str:
    """The club's own color, with its lightness brought into the band."""
    red, green, blue = colorsys.hsv_to_rgb(hue, saturation, value)
    _hue, lightness, hls_saturation = colorsys.rgb_to_hls(red, green, blue)
    lightness = min(max(lightness, MIN_LIGHTNESS), MAX_LIGHTNESS)
    red, green, blue = colorsys.hls_to_rgb(
        hue, lightness, max(hls_saturation, MIN_OUTPUT_SATURATION))
    return f"#{round(red * 255):02x}{round(green * 255):02x}{round(blue * 255):02x}"


def read_hex(value: object) -> Optional[tuple]:
    """A declared color as (hue, saturation, value), or None if it has none."""
    if not isinstance(value, str):
        return None
    text = value.strip().lstrip("#")
    if len(text) != 6:
        return None
    try:
        channels = [int(text[index:index + 2], 16) / 255 for index in (0, 2, 4)]
    except ValueError:
        return None
    hue, saturation, brightness = colorsys.rgb_to_hsv(*channels)
    if saturation < MIN_SATURATION or brightness < MIN_VALUE:
        return None
    return hue, saturation, brightness


def read_artwork(image: Image.Image) -> Optional[tuple]:
    """The most prominent chromatic color in a logo, weighted by opacity.

    The hue wins a vote over 36 buckets; the saturation and the value are then
    the MEDIANS within the winning bucket, so the club keeps its own color
    rather than a generated one at a fixed saturation.
    """
    buckets: Counter[int] = Counter()
    members: dict[int, list] = {}
    for red, green, blue, alpha in image.convert("RGBA").get_flattened_data():
        hue, saturation, brightness = colorsys.rgb_to_hsv(red / 255, green / 255, blue / 255)
        if (alpha < MIN_ALPHA or saturation < MIN_SATURATION
                or brightness < MIN_VALUE or brightness > MAX_PIXEL_VALUE):
            continue
        bucket = int(hue * 36) % 36
        buckets[bucket] += alpha
        members.setdefault(bucket, []).append((hue, saturation, brightness))
    if not buckets:
        return None
    winner = sorted(members[buckets.most_common(1)[0][0]])
    middle = len(winner) // 2
    return (sorted(h for h, _s, _v in winner)[middle],
            sorted(s for _h, s, _v in winner)[middle],
            sorted(v for _h, _s, v in winner)[middle])


def banked_artwork(key: str, entry: dict, assets: Optional[dict],
                   asset_dir: Optional[Path]) -> Optional[Image.Image]:
    """The club's full-color mark, however its league banks one."""
    if assets is not None:
        # The NFL's and the NBA's marks are inlined as data URIs beside the
        # page. `light` is the full-color one; `dark` is light-ink artwork.
        source = (assets.get(key) or {}).get("light")
        if not isinstance(source, str) or "," not in source:
            return None
        return Image.open(io.BytesIO(base64.b64decode(source.split(",", 1)[1])))
    logo = entry.get("logo")
    if logo is None or asset_dir is None:
        return None
    path = asset_dir / f"{logo}.png"
    return Image.open(path) if path.exists() else None


def league_colors(teams: dict, assets: Optional[dict],
                  asset_dir: Optional[Path]) -> dict:
    colors = {}
    for key, entry in teams.items():
        override = HUE_OVERRIDES.get(key)
        found = read_hex(override) if override else None
        if found is None and not override:
            for declared in entry.get("colors") or []:
                found = read_hex(declared)
                if found is not None:
                    break
        if found is None:
            image = banked_artwork(key, entry, assets, asset_dir)
            if image is not None:
                found = read_artwork(image)
        if found is not None:
            colors[key] = readable_color(*found)
    return colors


def main() -> None:
    tables = {}
    for league, teams_path, assets_path, asset_dir in LEAGUES:
        assets = json.loads(assets_path.read_text(encoding="utf-8")) if assets_path else None
        tables[league] = league_colors(read_window_json(teams_path), assets, asset_dir)
    body = json.dumps(tables, sort_keys=True, separators=(",", ":"))
    OUTPUT.write_text(
        "/* Generated by src/generate_club_brand_colors.py -- do not edit by hand.\n"
        "   The hue of each club's own color, emitted at one dark lightness so\n"
        "   ui/team_page.css can mix it into the hero in either theme. */\n"
        f"window.CLUB_BRAND_COLORS={body};\n", encoding="utf-8")
    counts = ", ".join(f"{league} {len(table)}" for league, table in sorted(tables.items()))
    print(f"Wrote {OUTPUT} ({counts})")


if __name__ == "__main__":
    main()
