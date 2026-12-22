// Only a College Football Playoff game wears the gold edge on the scoreboard.
//
// Austin, 2026-12-20, on the first version: "it seems ALL postseason games
// have the border, not just playoff games". A bowl dressed as a playoff game
// is a false statement about the game, so what is checked here is the
// predicate, the rendered page, and the stylesheet that makes the difference
// visible -- the three places it can quietly come undone.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');
const {JSDOM, ResourceLoader, VirtualConsole} = require('jsdom');
const {execFileSync} = require('node:child_process');

const root = path.resolve(__dirname, '..');
execFileSync('python3', ['build_dashboard.py', '--reuse-exports'], {cwd: root});
const shell = fs.readFileSync(path.join(root, 'ui/dashboard_shell.html'), 'utf8');
const DATA = JSON.parse(fs.readFileSync(path.join(root, 'ui/dashboard_data.json'), 'utf8'));

function sourceOf(name) {
  const m = shell.match(new RegExp(`function ${name}\\([^)]*\\) \\{[\\s\\S]*?\\n\\}`));
  assert.ok(m, `missing ${name}`);
  return m[0];
}

// --- the predicate ---------------------------------------------------------
// Built with a set of this test's own, so the answers are decisive whatever
// the season's real field happens to be today.
function predicate(ids) {
  const ctx = {CFP_GAME_IDS: new Set(ids.map(Number))};
  vm.createContext(ctx);
  vm.runInContext(sourceOf('isCfpGame') + '\nthis.is = isCfpGame;', ctx);
  return ctx.is;
}

test('a playoff game is marked and a bowl is not, however the id arrives', () => {
  const is = predicate([401874295, 401874342]);
  assert.equal(is(401874295), true);
  assert.equal(is('401874295'), true, 'the feed sends numbers, the DOM sends strings');
  assert.equal(is(401874403), false, 'a bowl was marked as a playoff game');
  // A missing id is not game zero. `Number(null)` is 0, so this is only
  // decisive against a set that holds 0 -- the recurring coercion trap.
  const withZero = predicate([0, 401874295]);
  assert.equal(withZero(null), false, 'a missing id coerced to game zero');
  assert.equal(withZero(undefined), false);
  assert.equal(withZero(''), false, 'an empty id coerced to game zero');
  assert.equal(withZero(0), true, 'a real game zero must still be marked');
  assert.equal(is(null), false);
  assert.equal(is(undefined), false);
});

test('an empty or absent list marks nothing', () => {
  assert.equal(predicate([])(401874295), false);
  // The page's own fallback when the payload predates the key.
  const ctx = {UPCOMING: {}};
  vm.createContext(ctx);
  vm.runInContext(
    shell.match(/^const CFP_GAME_IDS = new Set\(.*$/m)[0] + '\nthis.ids = CFP_GAME_IDS;', ctx);
  assert.equal(ctx.ids.size, 0, 'an older payload must mark nothing, not everything');
});

// --- the stylesheet --------------------------------------------------------
test('the gold is on the playoff card alone, and it is the shared gold', () => {
  const base = shell.slice(shell.indexOf('\n  .live-card {'));
  const baseRule = base.slice(0, base.indexOf('}'));
  assert.ok(!/--card-gold/.test(baseRule),
    'every scoreboard card is gold again, playoff or not');
  assert.match(baseRule, /border: 1px solid #53605c;/, 'the quiet line is gone');
  const at = shell.indexOf('\n  .live-card.is-cfp {');
  assert.ok(at > 0, 'no rule marks a playoff card');
  assert.match(shell.slice(at, shell.indexOf('}', at)),
    /border: 2px solid var\(--card-gold\);/);
});

// --- the page ---------------------------------------------------------------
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

test('the marked cards on Home are exactly the payload\u2019s playoff games', async () => {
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
  // FINALLY, not a closing line: the page arms a repeating refresh timer, so a
  // window left open keeps `node --test` alive after the run and the whole
  // suite hangs instead of reporting. A FAILING assertion is exactly when that
  // bites, which is how it was found.
  try {
    const d = dom.window.document;
    await until(() => d.querySelector('#live-games')?.querySelector('.live-card'));
    const cards = [...d.querySelectorAll('.live-card')];
    assert.ok(cards.length > 0);
    const drawn = new Set(cards.map(c => Number(c.dataset.liveId)));
    const payload = new Set((DATA.upcoming.cfp_game_ids || []).map(Number));
    // Whatever the slate holds today, the two sets have to agree: every drawn
    // playoff game marked and nothing else. Keyed to the payload rather than
    // to a count, so a data refresh cannot turn this red.
    const marked = new Set(cards.filter(c => c.classList.contains('is-cfp'))
      .map(c => Number(c.dataset.liveId)));
    const expected = new Set([...payload].filter(id => drawn.has(id)));
    assert.deepEqual([...marked].sort(), [...expected].sort());
    for (const c of cards) {
      assert.equal(c.classList.contains('is-cfp'), expected.has(Number(c.dataset.liveId)),
        'wrong marking on game ' + c.dataset.liveId);
    }
  } finally {
    dom.window.close();
  }
});
