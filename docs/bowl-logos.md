# Bowl logos on game cards

A bowl game now says which bowl it is. The Home scoreboard card carries the
bowl's mark and short name in its meta strip, and the game page carries the
mark with the bowl's full sponsored name under the badges. Everything else is
unchanged: a regular-season game and a bowl we have no artwork for look exactly
as they did.

## Where the identity comes from

CFBD has carried the bowl's name on every bowl game all along, in its `notes`
field — "Allstate Sugar Bowl", "College Football Playoff Quarterfinal at the
Rose Bowl Presented by Prudential". The site never published it: the games
export carries a phase (`regular`, `bowl`, `cfp`) and nothing finer.

- `scheduled_games.notes` has always held it.
- `games.notes_text` is new (an additive, display-only column in
  `src/load_games.py`, filled on the next re-fetch of a season), so a bowl keeps
  its identity after it is played.
- `src/bowl_marks.py` resolves a note to a bowl against
  `data/reference/bowls.json` and writes `DATA.bowls` into
  `ui/dashboard_data.json`:
  `{"marks": {slug: {name, short, src}}, "games": {game_id: slug}}`.

**The match is on the note, never the venue.** The playoff quarterfinals *are*
the New Year's Six bowls and are played in those stadiums, so a venue match
would brand any game in Pasadena the Rose Bowl. It is also never taken from
this project's own bracket, which is an Elo stand-in for the committee and can
disagree with the real field.

## The artwork is dated

A bowl's logo changes when its sponsor does, so each registry entry states the
seasons its committed art is correct for (`first_season` / `last_season`) and a
game outside that range gets no mark at all. The seventeen marks committed
here are the 2026 season's: the New Year's Six (Rose, Sugar, Orange, Cotton,
Peach, Fiesta), Pop-Tarts, and Puerto Rico, Independence, Cure, New Orleans,
Armed Forces, Poinsettia, Frisco, New Mexico, Hawaiʻi and Pinstripe.
Widening a range means finding that season's artwork, not editing the bound.

## Adding a bowl

1. Trim the artwork to its ink and save it 256 px on its long side as
   `ui/assets/bowls/<slug>.png`.
2. Add an entry to `data/reference/bowls.json`: slug, full `name`, `short` name
   for a card, lower-cased `patterns` to look for in the note, and the season
   range the art is right for.
3. Rebuild (`python3 build_dashboard.py`) — the mark is cache-stamped with the
   file's own hash, so new art invalidates the old image by itself.

A slug with no committed file never reaches the payload: a card must not
reserve room for a mark that cannot load.

## Why a bowl mark sits on a plate when a team logo does not

Team logos are drawn bare, with a quiet wash of the page's ink only behind one
measured dim (`src/logo_contrast.py`). Bowl logos are sponsor lockups drawn for
a white background: measured with that same rule, every one of them loses a
quarter to a half of its ink to below 3:1 contrast on at least one of the
site's two page backgrounds — the Rose Bowl's arc of black text vanishes on
the dark page, the Fiesta Bowl's white field on the light one. On the plate
itself the same measurement runs the other way: 52% to 78% of each of the ten
marks added on 2026-12-22 clears 3:1 there. A wash of page ink is not enough
for black text, so every mark sits on the same near-white plate, the
background they were drawn for, on both themes. It carries no brand colour, and
it is behind artwork rather than behind a monogram, so it is not the old logo
chip coming back.
