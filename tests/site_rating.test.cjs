/* THE RATING AS THE TYPOGRAPHY.
 *
 * Austin's audit, item 4: "Elo should look like the headline number on every
 * surface it appears on, the way it already does on the team hero -- not like
 * another column." It did not. A club page said
 * "45-20 · rating 1612 · ranked #3 of 30" in a 12px grey sentence; a board
 * drew the rating at the same weight as the conference beside it; and the
 * densest screen on the site, the basketball scoreboard, drew no rating at
 * all although every game in its export carries both clubs' Elo.
 *
 * ui/site_rating.css is the one treatment. These tests are the same shape as
 * tests/site_shell.test.cjs and tests/site_tables.test.cjs, because a shared
 * stylesheet is only shared while every page still uses it.
 */
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const UI = path.join(__dirname, '..', 'ui');
const read = name => fs.readFileSync(path.join(UI, name), 'utf8');

const BUILT = ['nfl.html', 'nba.html', 'basketball.html', 'dashboard.html'];
const SOURCES = ['nfl.html', 'nba.html', 'basketball.html',
                 'dashboard_shell.html'];
const SCOREBOARDS = ['nfl.html', 'nba.html', 'basketball.html'];

test('every league page links the shared rating style', () => {
  for (const page of BUILT) {
    assert.match(read(page),
      /<link rel="stylesheet" href="site_rating\.css\?v=[0-9a-f]{12}">/,
      `${page} links ui/site_rating.css, stamped`);
  }
});

test('the tile sets the number as the headline and the rest as its caption',
  () => {
    const sheet = read('site_rating.css');
    // The value. Football's team hero drew it at 22-30px against a 10px
    // label; a 13px value in a 13px tile is the thing this file exists to
    // stop, so the floor is asserted rather than the exact clamp.
    const value = sheet.match(
      /\.stat-tile \.val,\s*\n\.team-stat \.val \{([^}]*)\}/);
    assert.ok(value, 'the sheet sets the tile value');
    const floor = value[1].match(/font-size: clamp\((\d+(?:\.\d+)?)px/);
    assert.ok(floor, 'the value size is a clamp');
    assert.ok(Number(floor[1]) >= 20,
      `the headline is at least 20px, not ${floor[1]}px`);
    assert.match(value[1], /color: var\(--amber\)/);
    // The label and the caption are deliberately small: a tile with three
    // lines the same size has no headline.
    const label = sheet.match(/\.stat-tile \.lbl,\s*\n\.team-stat \.lbl \{([^}]*)\}/);
    assert.ok(label, 'the sheet sets the tile label');
    assert.match(label[1], /font-size: 10px/);
    assert.match(label[1], /text-transform: uppercase/);
    const sub = sheet.match(/\.stat-tile \.sub,\s*\n\.team-stat \.sub \{([^}]*)\}/);
    assert.ok(sub, 'the sheet sets the tile caption');
    assert.match(sub[1], /font-size: 11px/);
  });

test('the rating column is the anchor of a board row', () => {
  const sheet = read('site_rating.css');
  const rule = sheet.match(/^\.rating-val \{([^}]*)\}/m);
  assert.ok(rule, 'the sheet sets .rating-val');
  // Larger than the 14px the shared table style sets, so the eye lands on
  // the rating rather than on the record beside it.
  const size = rule[1].match(/font-size: (\d+(?:\.\d+)?)px/);
  assert.ok(size, '.rating-val states a size');
  assert.ok(Number(size[1]) > 14,
    `.rating-val is bigger than the 14px row, not ${size[1]}px`);
  assert.match(rule[1], /font-weight: 600/);
  assert.match(rule[1], /color: var\(--amber\)/);
});

test('every colour in the sheet comes from a token', () => {
  const sheet = read('site_rating.css');
  const colours = [...sheet.matchAll(/(?:^|[^-])color: ([^;]+);/g)]
    .map(match => match[1].trim());
  assert.ok(colours.length > 3, 'the sheet sets colours at all');
  for (const colour of colours) {
    assert.match(colour, /^(var\(--[a-z-]+\)|inherit|none)$/,
      `${colour} is a literal; this sheet is loaded by a cream page and a ` +
      'dark one and only the tokens know the difference');
  }
});

test('no page keeps a private copy of a rule this sheet owns', () => {
  // A private copy is invisible in a diff -- it simply wins or loses on
  // cascade order -- so it is checked here rather than left to a reviewer.
  // Anchored at the start of a line: a SCOPED refinement is fair
  // (`.an-grid .team-stat .val` shrinks the tiles of the analytics grid),
  // but a page restating the base rule is not.
  const OWNED = [
    /^\s*\.team-stat \.val \{/m,
    /^\s*\.stat-tile \.val \{/m,
    /^\s*\.team-stat \.lbl \{/m,
    /^\s*\.card \.side \.wp \{/m,
    /^\s*\.card \.side \.sub \{/m,
    /^\s*\.rating-val \{/m,
  ];
  for (const page of SOURCES) {
    const text = read(page);
    for (const rule of OWNED) {
      assert.doesNotMatch(text, rule,
        `${page} must not restate ${rule}; ui/site_rating.css owns it`);
    }
  }
});

test('every club page draws the rating as a tile, not as a sentence', () => {
  for (const page of SCOREBOARDS) {
    const text = read(page);
    assert.match(text, /function clubTiles\(/,
      `${page} builds the club tiles`);
    assert.match(text, /'stat-tiles'/, `${page} uses the shared grid`);
    assert.match(text, /'stat-tile'/, `${page} uses the shared tile`);
  }
  // And the sentences they replaced are gone, each in the wording that page
  // used. A tile that is added while the sentence stays says it twice.
  assert.doesNotMatch(read('nba.html'), /' · rating '/);
  assert.doesNotMatch(read('nfl.html'), /'Elo ' \+ app\.ratingText\(row\.rating\)\s*\+\s*' \(#'/);
});

test('the board rating cell carries the anchor class on all four leagues',
  () => {
    for (const page of SCOREBOARDS) {
      assert.match(read(page), /rating-val/,
        `${page} marks its rating cells`);
    }
    // Football's own name for this was `.coe-val`, which no other league
    // could read. It is gone, not aliased.
    assert.doesNotMatch(read('dashboard_shell.html'), /coe-val/);
    assert.match(read('dashboard_shell.html'), /num rating-val/);
  });

test('the basketball scoreboard card carries Elo and a win chance', () => {
  const text = read('basketball.html');
  // Both numbers are in the season payload already: home_elo, away_elo and
  // home_wp are on every game. The card simply never drew them.
  assert.match(text, /function winChanceCell\(game, side\)/);
  assert.match(text, /'Elo ' \+ app\.ratingText\(side\[3\]\)/);
  assert.match(text, /game\.away_elo/);
  assert.match(text, /game\.home_elo/);
  // The away side is the complement of the stored home probability, not a
  // second stored number.
  assert.match(text, /side === 'home' \? number : 1 - number/);
});
