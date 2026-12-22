// The first-round cards on the Playoff > Bracket view. They carry a win chance
// and two brand colours, so there are two ways for them to go quietly wrong:
// the number can stop being the model's own, and a label can fall off a bright
// brand colour. Both are checked here by driving the real page code and the
// real stylesheet -- an assertion on the shell's source text passes while the
// card is broken, which this project has been bitten by before.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');

const SHELL = path.join(__dirname, '..', 'ui', 'dashboard_shell.html');
const shell = fs.readFileSync(SHELL, 'utf8');

function sourceOf(name) {
  const match = shell.match(new RegExp(`function ${name}\\([^)]*\\) \\{[\\s\\S]*?\\n\\}`));
  assert.ok(match, `missing ${name}`);
  return match[0];
}

// The real card builder, with the real helpers it calls and stand-in data in
// the shape the export writes. Nothing about the card is re-implemented here.
function cardBuilder() {
  const ctx = {
    state: { year: 2026 },
    DATED_LOGOS: {
      Hosts: [{ start: 2000, end: null, src: 'assets/logos/hosts.png', darkSrc: 'assets/logos/hosts-dark.png' }],
      Visitors: [{ start: 2000, end: null, src: 'assets/logos/visitors.png' }],
    },
    DATED_CONFERENCE_LOGOS: {},
    TEAM_BRAND_COLORS: { Hosts: '#aa0000', Visitors: '#0000bb' },
    TEAMS: [{ id: 1, name: 'Hosts', slug: 'hosts' }, { id: 2, name: 'Visitors', slug: 'visitors' }],
    DATA: { team_records_by_year: { 2026: { 1: [11, 1, 0], 2: [9, 3, 0] } }, non_fbs_records_by_year: {} },
    // The real URL contract, so a card's team links are the page's own links.
    CfbNavigation: require('../ui/navigation.js'),
  };
  vm.createContext(ctx);
  vm.runInContext(
    'const TEAM_BY_NAME = new Map(TEAMS.map(t => [t.name, t]));\n' +
    [sourceOf('esc'), sourceOf('teamHref'), sourceOf('teamAnchor'), sourceOf('eloValue'),
     sourceOf('pickDatedLogoEntry'), sourceOf('logoMarkup'), sourceOf('seasonRecord'),
     sourceOf('hashHue'), sourceOf('initials'), sourceOf('probPct'), sourceOf('winProbability'),
     sourceOf('firstRoundCard')].join('\n') +
    '\nthis.card = firstRoundCard;', ctx);
  return ctx.card;
}

// A first-round game as src/export_dashboard_data.py writes one.
function game(extra = {}) {
  return Object.assign({
    home_seed: 5, away_seed: 12, home: 'Hosts', away: 'Visitors',
    home_conf: 'Big Conf', away_conf: 'Small Conf',
    home_rating: 1800, away_rating: 1700,
  }, extra);
}
const SIM_META = { n_sims: 10000, model: 'elo', scale: 400, home_field: 50 };

// WCAG 2.1 contrast, verbatim (the same arithmetic as tests/contrast.test.cjs).
const channel = v => (v / 255 <= 0.03928 ? v / 255 / 12.92 : Math.pow((v / 255 + 0.055) / 1.055, 2.4));
const rgb = hex => [0, 2, 4].map(i => parseInt(hex.replace('#', '').slice(i, i + 2), 16));
const luminance = hex => {
  const [r, g, b] = rgb(hex);
  return 0.2126 * channel(r) + 0.7152 * channel(g) + 0.0722 * channel(b);
};
const contrast = (a, b) => {
  const [hi, lo] = [luminance(a), luminance(b)].sort((x, y) => y - x);
  return (hi + 0.05) / (lo + 0.05);
};
const hex2 = n => Math.round(n).toString(16).padStart(2, '0');
// What a reader's eye actually gets where the scrim lies over a brand colour.
const over = (scrim, alpha, brand) => {
  const s = rgb(scrim), b = rgb(brand);
  return '#' + s.map((c, i) => hex2(c * alpha + b[i] * (1 - alpha))).join('');
};

test('the bar is the model\u2019s own win chance, host term included', () => {
  const card = cardBuilder();
  const html = card(game(), { sim_meta: SIM_META }, 2026);
  // Recomputed here from literals, not from the page's constants: a logistic on
  // the Elo gap over 400 with 50 added to the host.
  const pHome = 1 / (1 + Math.pow(10, (1700 - (1800 + 50)) / 400));
  const home = Math.round(pHome * 100);
  assert.equal(home, 70);
  assert.match(html, new RegExp(`cfp-bar-home" style="width:${home}%`));
  assert.match(html, new RegExp(`cfp-bar-away" style="width:${100 - home}%`));
  // The two segments fill the bar exactly, whatever the numbers are.
  const widths = [...html.matchAll(/class="cfp-bar-(?:away|home)" style="width:(\d+)%/g)]
    .map(m => Number(m[1]));
  assert.equal(widths.length, 2);
  assert.equal(widths[0] + widths[1], 100);
});

test('the host\u2019s edge is in the number, not just in the label', () => {
  const card = cardBuilder();
  // Equal ratings: the only thing that can separate these two is the host term,
  // so this fails outright if the card asks for a neutral-site chance.
  const html = card(game({ home_rating: 1700, away_rating: 1700 }), { sim_meta: SIM_META }, 2026);
  const home = Number(html.match(/class="cfp-bar-home" style="width:(\d+)%/)[1]);
  assert.ok(home > 50, `equal ratings gave the host ${home}%`);
  assert.equal(home, Math.round(100 / (1 + Math.pow(10, -50 / 400))));
});

test('no model parameters, no bar \u2014 never a bar from a guessed parameter', () => {
  const card = cardBuilder();
  for (const meta of [{}, { scale: 400 }, { home_field: 50 }, { scale: 0, home_field: 50 }]) {
    const html = card(game(), { sim_meta: meta }, 2026);
    assert.ok(!html.includes('cfp-bar'), `drew a bar from ${JSON.stringify(meta)}`);
  }
  // And a game with no rating on one side is not a 0 Elo.
  assert.ok(!card(game({ away_rating: null }), { sim_meta: SIM_META }, 2026).includes('cfp-bar'));
  // The card itself still renders in every one of those cases.
  assert.match(card(game({ away_rating: null }), { sim_meta: SIM_META }, 2026), /class="game-card"/);
});

test('the card carries both brand colours, both watermarks and both records', () => {
  const card = cardBuilder();
  const html = card(game(), { sim_meta: SIM_META }, 2026);
  assert.match(html, /--away-brand:#0000bb/);
  assert.match(html, /--home-brand:#aa0000/);
  // The watermark is decoration: no alt text, hidden from assistive tech, and
  // it takes the light-ink artwork where the set carries one.
  assert.match(html, /<img class="cfp-art cfp-art-home" src="assets\/logos\/hosts-dark\.png" alt="" aria-hidden="true"/);
  assert.match(html, /<img class="cfp-art cfp-art-away" src="assets\/logos\/visitors\.png" alt="" aria-hidden="true"/);
  // Conference and this season's record, on each side.
  assert.match(html, /Big Conf \u00b7 11\u20131 \u00b7 Elo 1800/);
  assert.match(html, /Small Conf \u00b7 9\u20133 \u00b7 Elo 1700/);
  assert.match(html, /Hosts hosts/);
  // The bar says in words what it draws in colour.
  assert.match(html, /aria-label="Visitors 30 percent, Hosts 70 percent to win this game"/);
});

test('a team with no registered brand colour still gets a card', () => {
  const card = cardBuilder();
  const html = card(game({ away: 'Nobody', away_conf: 'None' }), { sim_meta: SIM_META }, 2026);
  assert.match(html, /--away-brand:#304250/);
  assert.ok(!html.includes('cfp-art-away'), 'drew a watermark for a team with no artwork');
  assert.match(html, /class="game-card"/);
});

// --- the legibility floor -------------------------------------------------
// The card's background is two brand colours under one dark scrim, and a brand
// colour can be anything -- Oregon's yellow, Navy's gold, a white mark. So the
// floor is checked against the composite at the scrim's THINNEST point, over
// every colour the registry holds, for every ink the card puts on it.
const CARD_INKS = { 'a team name and the odds labels': '#f5f8fc',
                    'the host line and the host\u2019s name': '#f4bd51' };

/* The body of one CSS rule, from its brace to the one that MATCHES it.
 * Stopping at the first '\n  }' instead reads whatever follows a rule that
 * closes on its own last line, which is how an earlier version of this helper
 * measured the wrong card's scrim and passed while the right one was wrong. */
function ruleBody(rule) {
  const at = shell.indexOf(rule);
  assert.ok(at > 0, `no ${rule.trim()} rule`);
  const open = shell.indexOf('{', at);
  let depth = 0;
  for (let i = open; i < shell.length; i += 1) {
    if (shell[i] === '{') depth += 1;
    else if (shell[i] === '}') {
      depth -= 1;
      if (depth === 0) return shell.slice(open + 1, i);
    }
  }
  throw new Error(`${rule.trim()} is never closed`);
}

function cardScrim(rule = '\n  .game-card {') {
  const body = ruleBody(rule);
  // The scrim is the FIRST gradient layer, whether the rule writes it as
  // `background` or `background-image`; the brand colour is the layer under
  // it, and the card's border is not part of either.
  const layer = body.slice(body.search(/background(-image)?:/));
  const scrim = layer.slice(0, layer.indexOf(')') + 1);
  assert.match(scrim, /linear-gradient/, 'the card no longer layers a gradient over the brand colours');
  const stops = [...scrim.matchAll(/#([0-9a-f]{6})([0-9a-f]{2})/gi)]
    .map(m => ({ hex: '#' + m[1], alpha: parseInt(m[2], 16) / 255 }));
  assert.ok(stops.length >= 2, 'the card no longer layers a scrim over the brand colours');
  // The thinnest stop is the one a label can be least protected by.
  return stops.reduce((a, b) => (b.alpha < a.alpha ? b : a));
}

test('every brand colour the registry holds keeps the card\u2019s labels readable', () => {
  const scrim = cardScrim();
  // The shell is a template: the colours themselves live in the file
  // build_dashboard.py inlines, which is what ships.
  const brands = JSON.parse(fs.readFileSync(
    path.join(__dirname, '..', 'ui', 'team_brand_colors.json'), 'utf8'));
  const names = Object.keys(brands);
  assert.ok(names.length > 100, `only ${names.length} brand colours read`);
  // Pure white is not in the registry but is the worst case a brand colour can
  // approach, so the floor is proved there too.
  for (const [where, ink] of Object.entries(CARD_INKS)) {
    for (const brand of [...names.map(n => brands[n]), '#ffffff']) {
      const ratio = contrast(ink, over(scrim.hex, scrim.alpha, brand));
      assert.ok(ratio >= 4.5,
        `${where} measures ${ratio.toFixed(2)}:1 over ${brand} under the card's scrim`);
    }
  }
});

test('the card\u2019s inks are the ones the stylesheet actually sets', () => {
  // A floor proved for an ink the card no longer uses is protection that is not
  // there, so the two lists are held together.
  const at = shell.indexOf('\n  .cfp-host {');
  assert.ok(at > 0, 'no .cfp-host rule');
  assert.match(shell.slice(at, shell.indexOf('}', at)), /color: #f4bd51/);
  // The away name takes the card's own light ink, NOT the link gold it would
  // otherwise inherit from .team-link -- the same trap the team panels hit.
  const nameAt = shell.indexOf('\n  .team-chip .name {');
  assert.ok(nameAt > 0, 'no .team-chip .name rule');
  assert.match(shell.slice(nameAt, shell.indexOf('}', nameAt)), /color: #f5f8fc/);
  const homeAt = shell.indexOf('\n  .team-chip.home .name {');
  assert.match(shell.slice(homeAt, shell.indexOf('}', homeAt)), /color: #f4bd51/);
  // The gold edge, in the same gold -- a second warm colour on one card would
  // read as a mistake.
  const card = ruleBody('\n  .game-card {');
  // The gold edge, declared once on :root and shared with the Home scoreboard
  // card, so the two cannot drift to two different golds. Literal hex at the
  // declaration, not a colour function: an unsupported one throws the whole
  // declaration away and a card would lose its border outright.
  assert.match(card, /border: \dpx solid var\(--card-gold\);/,
    'the card lost its gold edge');
  const root = ruleBody('\n  :root {');
  assert.match(root, /--card-gold: #f4bd51[0-9a-f]{2};/, 'the shared gold is gone');
  // Home's scoreboard card takes the same gold, but only when the game is a
  // playoff game (`.is-cfp`); a bowl keeps the quiet line. See
  // tests/live_cfp_marking.test.cjs for which cards get marked.
  const liveAt = shell.indexOf('\n  .live-card.is-cfp {');
  assert.ok(liveAt > 0, 'no .live-card.is-cfp rule');
  assert.match(shell.slice(liveAt, shell.indexOf('}', liveAt)),
    /border: \dpx solid var\(--card-gold\);/,
    'the Home scoreboard playoff card lost the shared gold edge');
  assert.match(shell.slice(shell.indexOf('\n  .game-card {'), shell.indexOf('\n  .cfp-art')),
    /color: #f5f8fc/);
});

/* THE SAME FLOOR ON HOME'S SCOREBOARD CARD. Its rows are the one brand colour
 * under a thinner scrim than the playoff card's, and the name inside is an
 * anchor, so it takes the theme's link colour unless a rule says otherwise.
 * It did, until 2026-12-22: the light theme's link colour measured 1.52:1 on
 * the worst club here. */
test('a scoreboard row\u2019s team name keeps the card ink, not the link colour', () => {
  // The row's name shares the panel label's rule -- see the comment there for
  // why it is one selector list and not two rules.
  const at = shell.indexOf('\n  .team-panel .team-link-name, .live-team .team-link-name {');
  assert.ok(at > 0, 'the scoreboard row name no longer pins an ink of its own');
  assert.match(shell.slice(at, shell.indexOf('}', at)),
    new RegExp('color: ' + CARD_INKS['a team name and the odds labels']));

  const scrim = cardScrim('\n  .live-team {');
  const brands = JSON.parse(fs.readFileSync(
    path.join(__dirname, '..', 'ui', 'team_brand_colors.json'), 'utf8'));
  const names = Object.keys(brands);
  assert.ok(names.length > 100, `only ${names.length} brand colours read`);
  // Unlike the playoff card, this one is NOT probed against pure white: its
  // scrim is deliberately thinner, because the row's whole point is to show
  // the club's colour, and a white club would defeat it however the ink is
  // chosen. The registry is what ships, and its worst colour leaves a wide
  // margin -- if a near-white club is ever registered, this fails then.
  for (const brand of names.map(n => brands[n])) {
    const ratio = contrast(CARD_INKS['a team name and the odds labels'],
                           over(scrim.hex, scrim.alpha, brand));
    assert.ok(ratio >= 4.5,
      `the scoreboard row's name measures ${ratio.toFixed(2)}:1 over ${brand}`);
  }
});
