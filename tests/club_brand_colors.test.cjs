/* THE GENERATED CLUB COLOR TABLE.
 *
 * src/generate_club_brand_colors.py writes ui/club_brand_colors.js: the hue of
 * each club's own color, re-emitted at the one dark lightness football's 139
 * school colors use, because ui/team_page.css mixes it into the hero at
 * percentages measured against THAT lightness. A club's own bright gold --
 * Iowa files #fcd116, Tennessee #ff8200 -- would blow the hero out.
 *
 * These do not re-derive the colors: Pillow's resampling moves a hue between
 * versions, and three of football's 139 already differ between two of them.
 * They hold the table to the three things a reader can see: every key is a
 * real club, every value is at the one lightness, and the clubs people open
 * are covered.
 */
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const UI = path.join(__dirname, '..', 'ui');
const read = name => fs.readFileSync(path.join(UI, name), 'utf8');

const windowJson = text => JSON.parse(
  text.slice(text.indexOf('=') + 1).trim().replace(/;$/, ''));

const TABLE = windowJson(read('club_brand_colors.js'));
const EXPORTS = {
  nfl: windowJson(read(path.join('data', 'nfl', 'teams.js'))),
  nba: windowJson(read(path.join('data', 'nba', 'teams.js'))),
  ncaambb: windowJson(read(path.join('data', 'ncaambb', 'teams.js'))),
};

function hls(hex) {
  const [red, green, blue] = [1, 3, 5].map(i => parseInt(hex.slice(i, i + 2), 16) / 255);
  const high = Math.max(red, green, blue);
  const low = Math.min(red, green, blue);
  const light = (high + low) / 2;
  const span = high - low;
  const sat = span === 0 ? 0 : span / (light < .5 ? high + low : 2 - high - low);
  return { light: light, sat: sat };
}

test('the table holds exactly the three leagues football is not in', () => {
  assert.deepEqual(Object.keys(TABLE).sort(), ['nba', 'ncaambb', 'nfl'],
    'football keeps its own ui/team_brand_colors.json, keyed by school name');
});

test('every key is a club that league actually exports', () => {
  for (const [league, colors] of Object.entries(TABLE)) {
    for (const key of Object.keys(colors)) {
      assert.ok(Object.prototype.hasOwnProperty.call(EXPORTS[league], key),
        key + ' is not a club in ' + league + '; a key the page never asks '
        + 'for is invisible -- the club silently keeps the neutral tint');
    }
  }
});

test('every value is the club\u2019s own color, inside the readable band', () => {
  // The numbers are LITERAL. Against the generator's own constants the
  // assertion is vacuous, and the band is the whole point: a navy at
  // lightness 0.08 washed into the hero at 13% is grey, which is what the
  // first cut of this looked like, and a highlighter yellow leaves the ink
  // nothing to sit on. Utah, Texas and BYU -- the three colors on this site
  // set by hand -- sit at 0.400, 0.375 and 0.361.
  let checked = 0;
  for (const colors of Object.values(TABLE)) {
    for (const [key, value] of Object.entries(colors)) {
      assert.match(value, /^#[0-9a-f]{6}$/, key + ' must be a 6-digit hex');
      const { light, sat } = hls(value);
      assert.ok(light >= .275 && light <= .465,
        key + ' is at lightness ' + light.toFixed(3) + ', outside 0.28-0.46');
      assert.ok(sat >= .44,
        key + ' is at saturation ' + sat.toFixed(3) + ', under 0.45: a club '
        + 'color that grey does not read as a color at all');
      checked += 1;
    }
  }
  assert.ok(checked > 400, 'the table must not be empty; checked ' + checked);
});

test('the clubs keep their OWN color, not one generated hue apart', () => {
  // The first cut emitted every club at one fixed lightness and saturation,
  // so the whole table was 36 shades of the same wash. These are the colors
  // a reader would name.
  const spread = new Set();
  for (const colors of Object.values(TABLE)) {
    for (const value of Object.values(colors)) spread.add(value);
  }
  assert.ok(spread.size > 250, 'only ' + spread.size + ' distinct colors over '
    + '426 clubs: the clubs\u2019 own saturation and lightness are being '
    + 'thrown away');
  const lights = Object.values(TABLE.ncaambb).map(v => hls(v).light);
  const span = Math.max(...lights) - Math.min(...lights);
  assert.ok(span > .12, 'every NCAAM club sits within ' + span.toFixed(3)
    + ' of the same lightness');
});

test('the clubs a reader can open are covered', () => {
  assert.ok(Object.keys(TABLE.nfl).length >= 31,
    'the NFL has 32 clubs and only the Raiders are silver and black');
  assert.ok(Object.keys(TABLE.nba).length >= 28,
    'the NBA has 30 clubs; the Nets and the Spurs carry no hue');
  // A club with banked artwork is one with a page worth opening.
  const withArt = Object.entries(EXPORTS.ncaambb)
    .filter(([, club]) => club.logo).map(([key]) => key);
  const covered = withArt.filter(key => TABLE.ncaambb[key]);
  assert.ok(withArt.length >= 360, 'the NCAAM export banks ' + withArt.length + ' marks');
  assert.ok(covered.length >= withArt.length - 5,
    'only ' + covered.length + ' of ' + withArt.length
    + ' NCAAM clubs with artwork carry a color');
});

test('a club with no chromatic color is left out, not given one', () => {
  assert.equal(TABLE.nfl['nfl:nflverse:franchise:LV'], undefined,
    'the Raiders are silver and black; inventing a hue for them is worse '
    + 'than ui/team_page.css’s neutral');
});

test('the generator names this file and the sources it reads', () => {
  const script = fs.readFileSync(
    path.join(__dirname, '..', 'src', 'generate_club_brand_colors.py'), 'utf8');
  assert.match(script, /ui\/club_brand_colors\.js/);
  for (const source of ['ui/data/nfl/teams.js', 'ui/data/nba/teams.js',
                        'ui/data/ncaambb/teams.js', 'ui/nfl_logo_assets.json',
                        'ui/nba_logo_assets.json', 'ui/assets/ncaambb']) {
    assert.ok(script.includes(source), 'the generator must read ' + source);
  }
});
