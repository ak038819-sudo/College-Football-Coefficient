/* THE TEAM PAGE, IN THE SITE'S OWN THEME, FOR ALL FOUR LEAGUES.
 *
 * Austin, 2026-12-15: "CAn we unify the look on team pages? the NCAAF ones
 * CLEARLY have more effort put into them than all the others." Two things were
 * wrong and this file guards both.
 *
 * 1. ui/team-modern.css opened by setting --bg, --panel, --ink and
 *    `color-scheme: dark` on `body:has(.team-header)`, so football's team page
 *    was the ONLY DARK SCREEN on a cream site -- and a THIRD palette, neither
 *    the site's cream nor the site's dark, for a reader in the dark theme. A
 *    LITERAL COLOUR is how that happens: a hex is right in one theme and wrong
 *    in the other. Neither sheet may hold one.
 * 2. The hero, the tiles and the tab bar lived on football's page alone. They
 *    are ui/team_page.css now, which all four link, and every rule in it has
 *    to name BOTH markups -- football's `.team-header` and the three preview
 *    pages' `.team-hero` -- or it silently styles one page and not the others.
 */
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');

const SHARED = fs.readFileSync('ui/team_page.css', 'utf8');
const FOOTBALL = fs.readFileSync('ui/team-modern.css', 'utf8');
const PAGES = ['ui/nfl.html', 'ui/nba.html', 'ui/basketball.html'];

// Comments carry hexes -- the measurements that chose the numbers are written
// down in them -- so they are stripped before the literal hunt.
function rules(css) {
  return css.replace(/\/\*[^]*?\*\//g, '');
}

test('neither team-page sheet holds a colour literal', () => {
  for (const [name, css] of [['ui/team_page.css', SHARED],
                             ['ui/team-modern.css', FOOTBALL]]) {
    const body = rules(css);
    const hexes = body.match(/#[0-9a-fA-F]{3,8}\b/g) || [];
    // `#tp-scouting` and `#tm-opponent-result` are id selectors, not colours.
    const colours = hexes.filter(h => /^#[0-9a-fA-F]{3,8}$/.test(h)
      && [3, 4, 6, 8].includes(h.length - 1));
    assert.deepEqual(colours, [],
      name + ' must hold no hex colour: ' + colours.join(', '));
    assert.doesNotMatch(body, /\brgba?\(/,
      name + ' must hold no rgb() literal');
    assert.doesNotMatch(body, /\bhsla?\(/,
      name + ' must hold no hsl() literal');
  }
});

test('neither sheet redefines the site palette or forces a colour scheme', () => {
  // THE EXACT REGRESSION. Any one of these turns the team page back into a
  // screen with a palette of its own.
  for (const [name, css] of [['ui/team_page.css', SHARED],
                             ['ui/team-modern.css', FOOTBALL]]) {
    const body = rules(css);
    for (const token of ['--bg', '--ink', '--ink-dim', '--panel', '--panel-2',
                         '--line', '--amber', '--amber-dim', '--green-hl',
                         '--red-ink']) {
      assert.doesNotMatch(body, new RegExp('(^|[;{\\s])' + token + '\\s*:'),
        name + ' must not redeclare ' + token + ': the page takes the four '
        + 'leagues’ own tokens, in whichever theme the reader is in');
    }
    assert.doesNotMatch(body, /color-scheme\s*:/,
      name + ' must not force a colour scheme');
  }
});

test('every hero rule names both markups IN THE SAME RULE', () => {
  // Football's hero is a string built in ui/dashboard_shell.html; the other
  // three build DOM. A rule that names one leaves the other unstyled, and the
  // page still renders, so nothing else catches it.
  //
  // The pair has to be in ONE rule, not merely both somewhere in the file:
  // `.team-hero.panel` appearing on the ::before rule says nothing about
  // whether the FRAME names it.
  const blocks = [...rules(SHARED).matchAll(/([^{}]+)\{[^{}]*\}/g)]
    .map(m => m[1].trim());
  const pairs = [
    ['.team-header.panel', '.team-hero.panel', 'the hero frame'],
    ['.team-header.panel::before', '.team-hero.panel::before', 'the artwork'],
    ['.team-header .team-header-main', '.team-hero .team-hero-main', 'the head row'],
    ['.team-header .team-title', '.team-hero .team-hero-name', 'the name'],
    ['.team-header .team-stats', '.team-hero .stat-tiles', 'the tile row'],
    ['.team-header .team-stat', '.team-hero .stat-tile', 'a tile'],
    ['.team-header .team-stat .lbl', '.team-hero .stat-tile .lbl', "a tile's label"],
    ['.team-header .team-stat .val', '.team-hero .stat-tile .val', "a tile's value"],
    ['.team-header .team-stat .sub', '.team-hero .stat-tile .sub', "a tile's caption"],
  ];
  // The selector EXACTLY, or that selector in a state. Not a prefix: football
  // has vocabulary of its own underneath the shared classes --
  // `.team-header .team-stat .elo-change` is one -- and a rule on a class the
  // other three do not have is not a rule that should name them.
  const exact = (selector, needle) => selector.split(',')
    .map(part => part.trim())
    .some(part => part === needle || part.startsWith(needle + ':'));
  for (const [football, preview, what] of pairs) {
    const owners = blocks.filter(selector => exact(selector, football));
    assert.ok(owners.length, what + ': no rule names ' + football);
    for (const selector of owners) {
      assert.ok(exact(selector, preview),
        what + ': the rule on `' + football + '` must name `' + preview
        + '` too, or it styles football alone \u2014 in: ' + selector);
    }
  }
});

test('the name is set in the collegiate face on all four', () => {
  // The face IS the site's character -- the wordmark and football's team
  // title -- and it was on no other league's club page.
  const block = SHARED.match(
    /\.team-header \.team-title,\s*\n\.team-hero \.team-hero-name \{[^}]*\}/);
  assert.ok(block, 'one rule must carry both names');
  assert.match(block[0], /font-family:\s*var\(--font-collegiate\)/);
  assert.match(block[0], /color:\s*var\(--ink\)/);
});

test('all four pages link the shared sheet', () => {
  for (const page of PAGES) {
    const html = fs.readFileSync(page, 'utf8');
    assert.match(html, /<link rel="stylesheet" href="team_page\.css\?v=[0-9a-f]{12}">/,
      page + ' must link the shared team-page sheet, stamped');
  }
  const build = fs.readFileSync('build_dashboard.py', 'utf8');
  assert.match(build, /TEAM_PAGE_CSS_PATH = Path\("ui\/team_page\.css"\)/);
  // In STYLESHEETS, so football links it; and in `required`, so a build
  // without it fails loudly rather than rendering an unstyled hero.
  const sheets = build.match(/^STYLESHEETS = \([^]*?\)$/m);
  assert.ok(sheets);
  assert.match(sheets[0], /TEAM_PAGE_CSS_PATH/);
  // BEFORE team-modern.css: the shared hero is the base and football's own
  // pieces refine it, so link order has to put the refinement last.
  assert.ok(sheets[0].indexOf('TEAM_PAGE_CSS_PATH')
    < sheets[0].indexOf('TEAM_MODERN_CSS_PATH'),
    'team_page.css must be linked before team-modern.css');
  const required = build.match(/required = \[[^]*?\]/);
  assert.ok(required);
  assert.match(required[0], /TEAM_PAGE_CSS_PATH/);
});

/* ---- The verdict colour, measured ------------------------------------- */

// `color-mix(in srgb, C p%, INK)` is a plain per-channel interpolation of the
// two sRGB colours, which is what this repeats.
function mix(hex, share, ink) {
  const read = h => [1, 3, 5].map(i => parseInt(h.slice(i, i + 2), 16));
  const [a, b] = [read(hex), read(ink)];
  return a.map((v, i) => v * share + b[i] * (1 - share));
}
function luminance(rgb) {
  const f = v => {
    const c = v / 255;
    return c <= 0.03928 ? c / 12.92 : Math.pow((c + 0.055) / 1.055, 2.4);
  };
  return 0.2126 * f(rgb[0]) + 0.7152 * f(rgb[1]) + 0.0722 * f(rgb[2]);
}
function contrast(a, b) {
  const [hi, lo] = [luminance(a), luminance(b)].sort((x, y) => y - x);
  return (hi + 0.05) / (lo + 0.05);
}

test("a school's verdict reads on the card in both themes", () => {
  // The share is not a taste: every colour in the registry was rendered as a
  // verdict on a real row in Chromium, in both themes, and 44% left 75 of them
  // under 4.5:1 on the dark card. This repeats that arithmetic so a later
  // change to the number cannot pass unnoticed.
  // The verdict belongs to the matchup meters, which are football's alone.
  const rule = FOOTBALL.match(/\.tm-edge-team \{[^}]*\}/);
  assert.ok(rule, 'the stylesheet must colour the team-edge verdict');
  assert.match(rule[0], /color-mix\(in srgb,/);
  assert.match(rule[0], /var\(--ink\)\)/,
    'the mix must be with the page’s own ink, which is what makes it '
    + 'right in BOTH themes');
  const share = rule[0].match(/var\(--tm-ink-mix,\s*(\d+)%\)/);
  assert.ok(share, 'the share must be written as a number');
  const fraction = Number(share[1]) / 100;

  const brands = Object.values(
    JSON.parse(fs.readFileSync('ui/team_brand_colors.json', 'utf8')));
  assert.ok(brands.length > 100, 'the registry must be the real one');
  // The two cards the verdict lands on, measured in Chromium: the light
  // theme's --tm-raised over cream, and the dark theme's over charcoal.
  const cards = [['light', '#1a1f1b', [217, 215, 204]],
                 ['dark', '#eef1ec', [34, 43, 37]]];
  for (const [theme, ink, card] of cards) {
    for (const brand of brands.concat(['#304250'])) {
      const ratio = contrast(mix(brand, fraction, ink), card);
      assert.ok(ratio >= 4.5,
        brand + ' mixed ' + share[1] + '% with the ' + theme + ' ink reads '
        + ratio.toFixed(2) + ':1 on that theme’s card');
    }
  }
  // And the opponent's half takes the same share, or one side of a matchup
  // would be legible and the other not.
  const opp = FOOTBALL.match(/\.tm-edge-opp \{[^}]*\}/);
  assert.ok(opp);
  assert.match(opp[0], new RegExp('var\\(--tm-ink-mix,\\s*' + share[1] + '%\\)'));
});

test('the school tint is declared on the body, not on :root', () => {
  // --team-page-color is written on <body>. A custom property resolves against
  // the element it is DECLARED on, so --tm-school declared at :root can never
  // see it -- :root is body's parent. Every team drew the neutral fallback
  // until this block existed, and the page still rendered, which is why it
  // went unnoticed.
  const block = SHARED.match(
    /body:has\(\.team-header\),\s*\nbody:has\(\.team-hero\) \{[^}]*\}/);
  assert.ok(block, 'the tint must be declared on the body');
  assert.match(block[0], /--tm-school:\s*var\(--team-page-color,/);
  for (const derived of ['--tm-card', '--tm-raised', '--tm-edge']) {
    assert.match(block[0], new RegExp(derived + ':\\s*color-mix'),
      derived + ' must be restated here, or it keeps the neutral value it '
      + 'resolved to at :root');
  }
  // The neutral set still exists, for the game page, which draws the same
  // meters with no school attached.
  const root = SHARED.match(/^:root \{[^}]*\}/m);
  assert.ok(root);
  assert.match(root[0], /--tm-school:\s*var\(--ink-dim\)/);
});

test('the rating reads on a tile the club has tinted, in both themes', () => {
  // ui/site_rating.css sets .val in var(--amber): 4.96:1 on the site's cream.
  // The tile carries 6% of the club's colour, which for a dark club takes it
  // to 4.43 -- measured in Chromium on the Cardinals and the Hawks. Football
  // hid it, because Texas's orange is a light tint and measured 4.61.
  const rule = SHARED.match(
    /\.team-header \.team-stat \.val,\s*\n\.team-hero \.stat-tile \.val \{[^}]*\}/);
  assert.ok(rule, 'the sheet must set the rating’s own ink on the tile');
  const share = rule[0].match(/color-mix\(in srgb, var\(--amber\) (\d+)%, var\(--ink\)\)/);
  assert.ok(share, 'the ink must be a mix of the amber with the page’s OWN '
    + 'ink: in the light theme that darkens it and in the dark theme it '
    + 'lifts it, so one rule is right in both');
  const fraction = Number(share[1]) / 100;

  const clubs = Object.values(JSON.parse(
    fs.readFileSync('ui/club_brand_colors.js', 'utf8')
      .replace(/^[\s\S]*?=/, '').trim().replace(/;$/, '')))
    .flatMap(table => Object.values(table));
  const schools = Object.values(
    JSON.parse(fs.readFileSync('ui/team_brand_colors.json', 'utf8')));
  const colors = clubs.concat(schools, ['#304250']);
  assert.ok(colors.length > 500, 'both registries must be the real ones, '
    + 'not one of them; got ' + colors.length);

  // How much of the club the tile actually carries is READ from the sheet,
  // not written here: a heavier tint is the other way to break this, and
  // against a hard-coded 6% that mutation passes.
  const tileRule = SHARED.match(
    /\.team-header \.team-stat,\s*\n\.team-hero \.stat-tile \{[^}]*\}/);
  assert.ok(tileRule, 'the sheet must give the tile its club tint');
  const tint = tileRule[0].match(
    /background: color-mix\(in srgb, var\(--team-profile-color, var\(--ink-dim\)\) (\d+)%, var\(--bg\)\)/);
  assert.ok(tint, 'the tint must be a share of the club over the page');

  // theme, --amber, --ink, the surface the tile mixes the club into (--bg).
  const themes = [['light', '#8f5c15', '#1a1f1b', '#f2f0e8'],
                  ['dark', '#e8a33d', '#eef1ec', '#0e1512']];
  for (const [theme, amber, ink, bg] of themes) {
    const label = mix(amber, fraction, ink);
    for (const club of colors) {
      const tile = mix(club, Number(tint[1]) / 100, bg);
      const ratio = contrast(label, tile);
      assert.ok(ratio >= 4.96, 'on the ' + theme + ' theme the rating reads '
        + ratio.toFixed(2) + ':1 over ' + club + '’s tile, under the '
        + '4.96 the amber gets on an untinted surface');
    }
  }
});

test('the hero lays its mark and name out from the left', () => {
  // ui/basketball.html's own `.clubhead` rule sets
  // `justify-content: space-between`. The shared rule is more specific but
  // declared nothing, so the cascade left it standing and the NCAAM club's
  // name sat against the right edge with the mark alone on the left -- one
  // hero of the four that did not match, on the day the shared hero shipped.
  const rule = SHARED.match(
    /\.team-header \.team-header-main,\s*\n\.team-hero \.team-hero-main \{[^}]*\}/);
  assert.ok(rule, 'the sheet must lay the hero’s main block out');
  assert.match(rule[0], /justify-content: flex-start/,
    'the shared rule must state the alignment, not inherit whichever one a '
    + 'page happens to own');
});
