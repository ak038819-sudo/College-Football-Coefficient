// A bowl game says WHICH bowl it is, on the Home scoreboard and on the game
// page. The phase the site already published says only "Bowl", and the mark
// comes from the provider's notes (src/bowl_marks.py), never from the venue:
// the playoff quarterfinals are played in the New Year's Six stadiums, so a
// venue match would brand any game in Pasadena the Rose Bowl.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');
const {JSDOM, ResourceLoader, VirtualConsole} = require('jsdom');
const {execFileSync} = require('node:child_process');

const root = path.resolve(__dirname, '..');
const shell = fs.readFileSync(path.join(root, 'ui/dashboard_shell.html'), 'utf8');
const DATA = JSON.parse(fs.readFileSync(path.join(root, 'ui/dashboard_data.json'), 'utf8'));

function sourceOf(name) {
  const m = shell.match(new RegExp(`function ${name}\\([^)]*\\) \\{[\\s\\S]*?\\n\\}`));
  assert.ok(m, `missing ${name}`);
  return m[0];
}

const ROSE = {name: 'Rose Bowl Game presented by Prudential', short: 'Rose Bowl',
  src: 'assets/bowls/rose.png?v=abc1234567'};
const FIESTA = {name: 'Vrbo Fiesta Bowl', short: 'Fiesta Bowl',
  src: 'assets/bowls/fiesta.png?v=def7654321'};

// The real helpers over a registry of this test's own, so the answers hold
// whatever this week's actual slate is.
function helpers(games, marks) {
  const ctx = {BOWLS: {marks, games}, esc: value => String(value)
    .replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;').replace(/'/g, '&#39;')};
  vm.createContext(ctx);
  vm.runInContext(sourceOf('bowlFor') + '\n' + sourceOf('bowlMarkImg') + '\n' + sourceOf('bowlTag') +
    '\nthis.bowlFor = bowlFor; this.img = bowlMarkImg; this.tag = bowlTag;', ctx);
  return ctx;
}

test('a game resolves to its bowl, and anything else to nothing', () => {
  const h = helpers({999: 'rose'}, {rose: ROSE});
  assert.equal(h.bowlFor(999).short, 'Rose Bowl');
  assert.equal(h.bowlFor('999').short, 'Rose Bowl', 'the DOM sends strings, the feed sends numbers');
  assert.equal(h.bowlFor(1000), null, 'a game with no note was given a bowl');
  // `Number(null)` is 0 and `Number('')` is 0: a missing id must not read as
  // game zero, the coercion this project has shipped three times.
  const withZero = helpers({0: 'rose'}, {rose: ROSE});
  assert.equal(withZero.bowlFor(null), null);
  assert.equal(withZero.bowlFor(undefined), null);
  assert.equal(withZero.bowlFor(''), null);
  assert.equal(withZero.bowlFor(0).short, 'Rose Bowl', 'a real game zero must still resolve');
  // A slug with no mark is not drawable; the card must fall back, not draw a
  // broken image.
  assert.equal(helpers({999: 'sugar'}, {rose: ROSE}).bowlFor(999), null);
});

test('the mark names the bowl for a screen reader and is escaped', () => {
  const h = helpers({1: 'rose', 2: 'fiesta'}, {rose: ROSE, fiesta: FIESTA});
  const plain = h.img(h.bowlFor(1), null);
  assert.match(plain, /src="assets\/bowls\/rose\.png\?v=abc1234567"/);
  assert.match(plain, /alt="Rose Bowl Game presented by Prudential"/);
  assert.match(plain, /class="bowl-mark"/, 'the plate is the same on both themes');
  assert.match(h.img(h.bowlFor(2), 'lg'), /class="bowl-mark lg"/);
  assert.equal(h.img(null, null), '');
  const nasty = helpers({1: 'x'}, {x: {name: '<script>"&', short: 'x', src: 'a.png?v="x'}});
  const html = nasty.tag(nasty.bowlFor(1), null);
  assert.doesNotMatch(html, /<script>/);
  assert.match(html, /&quot;/);
});

test('the tag shows the bowl\u2019s name beside the mark', () => {
  const h = helpers({1: 'rose'}, {rose: ROSE});
  const html = h.tag(h.bowlFor(1), null);
  assert.match(html, /<span class="bowl-name">Rose Bowl<\/span>/,
    'the name is what a reader who does not know the badge reads');
  assert.match(html, /title="Rose Bowl Game presented by Prudential"/);
  assert.equal(h.tag(null, null), '');
});

// --- the card and the page -------------------------------------------------
test('a scoreboard card wears the bowl it is, and no other card does', () => {
  const stub = {
    livePrediction: () => null, probPct: () => null, liveChanceFor: () => null,
    liveLabel: () => 'Final', liveTeam: () => '<div class="live-team"></div>',
    isCfpGame: () => false, UPCOMING_BY_ID: new Map(),
    esc: value => String(value).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/"/g, '&quot;'),
    BOWLS: {marks: {rose: ROSE}, games: {999: 'rose'}},
  };
  vm.createContext(stub);
  vm.runInContext(sourceOf('bowlFor') + '\n' + sourceOf('bowlMarkImg') + '\n' + sourceOf('bowlTag') +
    '\n' + sourceOf('renderLiveCard') + '\nthis.card = renderLiveCard;', stub);
  const bowl = stub.card({id: 999, status: 'completed', venue: 'Rose Bowl',
    away: {name: 'Visitors', points: 20}, home: {name: 'Hosts', points: 24}});
  assert.match(bowl, /class="bowl-tag"/);
  assert.match(bowl, /assets\/bowls\/rose\.png/);
  assert.match(bowl, /Rose Bowl<\/span>/);
  // The venue is the Rose Bowl here too, and it must not be what decided it.
  const other = stub.card({id: 1234, status: 'completed', venue: 'Rose Bowl',
    away: {name: 'Visitors', points: 20}, home: {name: 'Hosts', points: 24}});
  assert.doesNotMatch(other, /bowl-tag|bowl-mark/,
    'a game played at the Rose Bowl stadium was branded the Rose Bowl');
});

test('the stylesheet puts every bowl lockup on the same neutral plate', () => {
  const at = shell.indexOf('\n  .bowl-mark {');
  assert.ok(at > 0, 'no rule draws a bowl mark');
  const rule = shell.slice(at, shell.indexOf('}', at));
  // These lockups are drawn for a white background: measured with the team
  // logos' own contrast rule, each has a quarter to a half of its ink below
  // 3:1 on one of the two page backgrounds, so the plate is near-white and
  // the same on both themes rather than a per-theme wash of the page's ink.
  assert.match(rule, /background: #fbfbf7;/);
  assert.doesNotMatch(rule, /--plate|transparent/,
    'a bowl lockup left bare loses its black text on the dark page');
  assert.match(shell, /\.bowl-mark\.lg \{ height: 54px;/);
});

// --- the artwork the payload points at -------------------------------------
test('every mark the payload names is a file that is actually committed', () => {
  const marks = (DATA.bowls && DATA.bowls.marks) || {};
  assert.ok(Object.keys(marks).length > 0, 'the payload names no bowls at all');
  for (const [slug, mark] of Object.entries(marks)) {
    const file = path.join(root, 'ui', mark.src.split('?')[0]);
    assert.ok(fs.existsSync(file), `${slug}: no artwork at ${file}`);
    assert.match(mark.src, /\?v=[0-9a-f]{10}$/, `${slug}: the mark is not cache-stamped`);
    assert.ok(mark.name && mark.short, `${slug}: a mark with no name cannot be read`);
  }
  for (const slug of Object.values((DATA.bowls && DATA.bowls.games) || {})) {
    assert.ok(marks[slug], `game mapped to ${slug}, which has no mark`);
  }
});

class LocalAssets extends ResourceLoader {
  fetch(url) {
    const filename = path.resolve(root, '.' + new URL(url).pathname);
    if (!filename.startsWith(root + path.sep) || !filename.endsWith('.js')) return null;
    return Promise.resolve(fs.readFileSync(filename));
  }
}
async function until(predicateFn) {
  for (let i = 0; i < 400; i++) { if (predicateFn()) return; await new Promise(r => setTimeout(r, 10)); }
  throw new Error('the scoreboard never drew');
}

test('Home draws the mark on exactly the payload\u2019s bowl games', async () => {
  execFileSync('python3', ['build_dashboard.py', '--reuse-exports'], {cwd: root});
  const vc = new VirtualConsole(); vc.on('jsdomError', () => {});
  const dom = new JSDOM(fs.readFileSync(path.join(root, 'ui/dashboard.html'), 'utf8'), {
    url: 'http://dashboard.test/ui/dashboard.html', runScripts: 'dangerously',
    resources: new LocalAssets(), pretendToBeVisual: true, virtualConsole: vc,
    beforeParse(w) {
      w.matchMedia = q => ({matches: false, media: q, addEventListener(){}, removeEventListener(){},
                            addListener(){}, removeListener(){}});
      w.scrollTo = () => {}; w.HTMLElement.prototype.scrollIntoView = () => {};
      w.fetch = async url => {
        const file = String(url).split('?')[0];
        return {ok: true, json: async () => JSON.parse(fs.readFileSync(path.join(root, 'ui', file), 'utf8'))};
      };
    }});
  // FINALLY: the page arms a repeating refresh timer, and a window left open
  // keeps `node --test` alive long after the run -- a green suite that never
  // exits, which this repo has already been bitten by once.
  try {
    const d = dom.window.document;
    await until(() => d.querySelector('#live-games')?.querySelector('.live-card'));
    const cards = [...d.querySelectorAll('.live-card')];
    assert.ok(cards.length > 0);
    const mapped = (DATA.bowls && DATA.bowls.games) || {};
    for (const card of cards) {
      const id = String(card.dataset.liveId);
      const img = card.querySelector('.bowl-mark');
      if (mapped[id]) {
        assert.ok(img, `game ${id} is ${mapped[id]} and drew no mark`);
        assert.equal(img.getAttribute('src'), DATA.bowls.marks[mapped[id]].src);
      } else {
        assert.equal(img, null, `game ${id} drew a bowl mark it has no bowl for`);
      }
    }
  } finally {
    dom.window.close();
  }
});
