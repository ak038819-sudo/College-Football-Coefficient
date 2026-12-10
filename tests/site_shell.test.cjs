/* ONE SHELL FOR FOUR LEAGUES.
 *
 * Austin, 2026-12-09: "The way information is displayed is poor, and it lacks
 * any sort of character." The character was on the football masthead and
 * nowhere else -- a logo mark, a collegiate wordmark split amber at "cast", a
 * 3px rule under the head and navigation in the display face. The NFL, NBA
 * and college basketball pages had a plain serif "Elocast", no mark, and a
 * 14px grey tab rail. ui/site_shell.css and ui/site_shell.js are that
 * masthead, for all four.
 *
 * These tests exist because a shared file is only shared while every page
 * still uses it. The three things that can quietly come apart are: a page
 * dropping the stylesheet, a page keeping a private copy of a rule the sheet
 * owns (which wins or loses on cascade order and is invisible in a diff), and
 * a page building its own controls again. One test each.
 */
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { JSDOM } = require('jsdom');

const UI = path.join(__dirname, '..', 'ui');
const read = name => fs.readFileSync(path.join(UI, name), 'utf8');

// dashboard_shell.html is the football page's SOURCE; build_dashboard.py links
// the sheet into ui/dashboard.html through STYLESHEETS, so the generated page
// is what gets checked for the link and the source for everything else.
const BUILT = ['nfl.html', 'nba.html', 'basketball.html', 'dashboard.html'];
const SOURCES = ['nfl.html', 'nba.html', 'basketball.html',
                 'dashboard_shell.html'];
// The three that BUILD their head in JavaScript. Football's is static markup
// with real anchors, which middle-click and copy as links.
const BUILDERS = ['nfl.html', 'nba.html', 'basketball.html'];

test('every league page links the shared masthead', () => {
  for (const page of BUILT) {
    assert.match(read(page), /<link rel="stylesheet" href="site_shell\.css\?v=[0-9a-f]{12}">/,
                 `${page} links ui/site_shell.css, stamped`);
  }
});

test('every league page wears the shared masthead markup', () => {
  for (const page of SOURCES) {
    const html = read(page);
    const head = html.slice(html.indexOf('<header class="top site-head">'),
                            html.indexOf('</header>'));
    assert.ok(head.length > 0, `${page} has the shared masthead`);
    // The four things that were football's alone.
    assert.match(head, /<img class="masthead-mark"/, `${page} has the mark`);
    assert.match(head, /Elo<span>cast<\/span>/, `${page} splits the wordmark`);
    assert.match(head, /class="(?:title-block |)site-brand/,
                 `${page} wraps the wordmark`);
    assert.match(head, /<nav class="tabs site-tabs"/,
                 `${page} draws the shared tabs, inside the head`);
  }
});

test('the collegiate face is declared wherever the wordmark is drawn', () => {
  // ui/site_shell.css sets the wordmark in var(--font-collegiate). A page
  // that links the sheet and does not declare the token falls through to
  // Georgia, and only that one page does -- which is exactly the kind of
  // drift this sheet exists to end.
  assert.match(read('site_shell.css'),
               /\.site-head h1 \{[^}]*--font-collegiate/,
               'the wordmark asks for the collegiate face');
  for (const page of SOURCES) {
    const html = read(page);
    assert.match(html, /--font-collegiate:\s*'Graduate'/,
                 `${page} declares the token`);
    assert.match(html, /fonts\.googleapis\.com[^"]*family=Graduate/,
                 `${page} loads the face`);
  }
});

test('no page keeps a private copy of a rule the sheet owns', () => {
  // A second copy does not show up as a conflict anywhere: it simply wins or
  // loses on cascade order, and the page it is on drifts from the other
  // three. These are the selectors the sheet owns outright.
  const OWNED = [/^\s*\.leagues \{/m, /^\s*nav\.tabs \{/m,
                 /^\s*\.preview-note \{/m, /^\s*\.badge \{/m,
                 /^\s*\.header-links \{/m, /^\s*\.nav-row \{/m,
                 /^\s*\.title-block h1 \{/m, /^\s*\.masthead-mark \{/m];
  for (const page of SOURCES) {
    const html = read(page);
    // Only the page's own <style>; its markup and scripts may name anything.
    const css = html.slice(html.indexOf('<style>'), html.lastIndexOf('</style>'));
    for (const rule of OWNED) {
      assert.doesNotMatch(css, rule,
        `${page} must leave ${rule} to ui/site_shell.css`);
    }
  }
});

test('no page builds its own league pills or tabs any more', () => {
  for (const page of BUILDERS) {
    const html = read(page);
    assert.match(html, /<script src="site_shell\.js\?v=[0-9a-f]{12}"><\/script>/,
                 `${page} loads the shared builders`);
    assert.match(html, /shell\.leaguePills\(/, `${page} uses the shared pills`);
    assert.match(html, /shell\.navTabs\(/, `${page} uses the shared tabs`);
    // The tell-tale of a hand-rolled copy: the registry walked on the page.
    assert.doesNotMatch(html, /\.launchedLeagues\([^)]*\)\.forEach/,
                        `${page} no longer walks the registry itself`);
  }
});

/* --- the builders themselves ---------------------------------------------
 *
 * Driven against the real registry, because what the controls say and where
 * they go is the registry's answer and copying it here would pass however
 * wrong both were.
 */
const shell = require('../ui/site_shell.js');
const registry = require('../ui/ncaambb_app.js');

function host() {
  const dom = new JSDOM('<!doctype html><div id="h"></div>');
  global.document = dom.window.document;
  return { dom, node: dom.window.document.getElementById('h') };
}

test('the pills are every launched league, with this one pressed', () => {
  const { dom, node } = host();
  const made = shell.leaguePills(node, registry, registry.NFL, () => {});
  const want = registry.launchedLeagues(registry.NFL);
  assert.equal(made.length, want.length);
  assert.deepEqual(made.map(b => b.textContent), want.map(e => e.picker));
  // An abbreviation is a poor accessible name on its own.
  assert.deepEqual(made.map(b => b.getAttribute('aria-label')),
                   want.map(e => e.pickerTitle));
  const pressed = made.filter(b => b.getAttribute('aria-pressed') === 'true');
  assert.equal(pressed.length, 1);
  assert.equal(pressed[0].dataset.league, registry.NFL);
  dom.window.close();
});

test('a pill opens the page the registry names, and its own opens nothing', () => {
  // The bug this guards: ui/basketball.html once carried its own
  // league-to-page map and sent every league but its own to college
  // football, so tapping NFL there opened the wrong sport.
  for (const current of [registry.NFL, registry.NBA, registry.BASKETBALL]) {
    const { dom, node } = host();
    const went = [];
    const made = shell.leaguePills(node, registry, current, url => went.push(url));
    for (const button of made) button.dispatchEvent(
      new dom.window.MouseEvent('click', { bubbles: true }));
    const others = made.filter(b => b.dataset.league !== current);
    assert.deepEqual(went, others.map(b => registry.pageFor(b.dataset.league)));
    assert.ok(!went.includes(registry.pageFor(current)),
              'the page you are on navigates nowhere');
    dom.window.close();
  }
});

test('an unready tab is drawn disabled, or left out, and never pressed', () => {
  const ready = name => name !== 'stats';
  const { dom, node } = host();

  const disabled = shell.navTabs(node, registry, { current: 'stats', ready });
  assert.equal(disabled.length, registry.tabs().length);
  const stats = disabled.find(b => b.dataset.tab === 'stats');
  assert.equal(stats.disabled, true);
  // Current AND unready: the page may hold a route to a tab it cannot draw.
  // Marking it pressed would say the reader is on a tab that is not there.
  assert.equal(stats.getAttribute('aria-pressed'), 'false');

  const hidden = shell.navTabs(node, registry,
    { current: 'home', ready, hideUnready: true });
  assert.equal(hidden.length, registry.tabs().length - 1);
  assert.ok(!hidden.some(b => b.dataset.tab === 'stats'));
  assert.equal(hidden.find(b => b.dataset.tab === 'home')
    .getAttribute('aria-pressed'), 'true');
  dom.window.close();
});

test('pressing a tab calls the page back, and a disabled one does not', () => {
  const { dom, node } = host();
  const picked = [];
  const made = shell.navTabs(node, registry, {
    current: 'home',
    ready: name => name !== 'stats',
    onPick: name => picked.push(name)
  });
  for (const button of made) button.dispatchEvent(
    new dom.window.MouseEvent('click', { bubbles: true }));
  assert.deepEqual(picked,
    registry.tabs().map(pair => pair[0]).filter(name => name !== 'stats'));
  dom.window.close();
});

test('the five tabs come from the registry, in its order and its words', () => {
  const { dom, node } = host();
  const made = shell.navTabs(node, registry, { current: 'home' });
  assert.deepEqual(made.map(b => [b.dataset.tab, b.textContent]),
                   registry.tabs());
  dom.window.close();
});
