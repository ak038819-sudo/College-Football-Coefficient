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

/* ---- The one bottom bar -----------------------------------------------
 *
 * On a phone the five tabs are a bar at the foot of the screen. There were
 * two of these: `nav.site-tabs`, five words, which painted EVERY tab amber
 * and so marked nothing, and football's `.app-tabs`, five icon links with
 * the current one marked, drawn only in an installed window. The icon bar
 * was the better of the two and only one page had it. These hold the
 * survivor to carrying what that bar needs, in all four leagues.
 */

test('a tab is a real link when the page gives it a hash', () => {
  // A SECTION HAS AN ADDRESS. `#league=nfl&section=teams` has worked typed
  // all along, but the control was a <button>, so it could not be
  // middle-clicked, copied or sent -- the same fault the people rows had.
  const { dom, node } = host();
  const made = shell.navTabs(node, registry, {
    current: 'standings',
    href: name => '#league=nfl' + (name === 'home' ? '' : '&section=' + name)
  });
  assert.deepEqual(made.map(a => a.tagName), made.map(() => 'A'));
  assert.deepEqual(made.map(a => a.getAttribute('href')),
    registry.tabs().map(pair =>
      '#league=nfl' + (pair[0] === 'home' ? '' : '&section=' + pair[0])));
  // aria-current is what a navigation LINK says; aria-pressed is a button's
  // word and must not be on an anchor as well.
  const current = made.filter(a => a.getAttribute('aria-current') === 'page');
  assert.equal(current.length, 1);
  assert.equal(current[0].dataset.tab, 'standings');
  assert.deepEqual(made.filter(a => a.hasAttribute('aria-pressed')), []);
  dom.window.close();
});

test('a tab link routes once: the press, not the browser', () => {
  // Both would move the reader, and both together push two history entries
  // for one move, so Back lands on the screen they just left.
  const { dom, node } = host();
  const picked = [];
  const made = shell.navTabs(node, registry, {
    current: 'home', href: name => '#section=' + name,
    onPick: name => picked.push(name)
  });
  const events = made.map(a => {
    const event = new dom.window.MouseEvent('click',
      { bubbles: true, cancelable: true });
    a.dispatchEvent(event);
    return event.defaultPrevented;
  });
  assert.deepEqual(picked, registry.tabs().map(pair => pair[0]));
  assert.deepEqual(events, made.map(() => true));
  dom.window.close();
});

test('a modified click is left to the browser', () => {
  // Cmd or Ctrl opens the section in a new tab, Shift in a new window, the
  // middle button in a background tab. Cancelling those would take away the
  // whole reason these are links rather than buttons, and would move the
  // reader off the tab they were reading from as well.
  for (const held of [{ metaKey: true }, { ctrlKey: true }, { shiftKey: true },
                      { altKey: true }, { button: 1 }]) {
    const { dom, node } = host();
    const picked = [];
    const made = shell.navTabs(node, registry, {
      current: 'home', href: name => '#section=' + name,
      onPick: name => picked.push(name)
    });
    const stats = made.find(a => a.dataset.tab === 'stats');
    const event = new dom.window.MouseEvent('click',
      Object.assign({ bubbles: true, cancelable: true }, held));
    stats.dispatchEvent(event);
    assert.equal(event.defaultPrevented, false, JSON.stringify(held));
    assert.deepEqual(picked, [], JSON.stringify(held));
    dom.window.close();
  }
});

test('a tab the league cannot draw stays a disabled button', () => {
  // An <a> cannot be disabled. A tab with no panel behind it must not be a
  // link a reader can follow, so it keeps the element that can refuse.
  const { dom, node } = host();
  const made = shell.navTabs(node, registry, {
    current: 'home', ready: name => name !== 'stats',
    href: name => '#section=' + name
  });
  const stats = made.find(b => b.dataset.tab === 'stats');
  assert.equal(stats.tagName, 'BUTTON');
  assert.equal(stats.disabled, true);
  assert.equal(stats.hasAttribute('href'), false);
  assert.deepEqual(made.filter(b => b.dataset.tab !== 'stats')
    .map(a => a.tagName), ['A', 'A', 'A', 'A']);
  dom.window.close();
});

test('every tab carries an icon that draws and a label of its own', () => {
  // Five words in a 37px strip read as a footer, not as the way around the
  // site. An EMPTY <svg> satisfies a search for an icon and draws nothing,
  // so the shapes inside it are what is checked.
  const { dom, node } = host();
  const made = shell.navTabs(node, registry, { current: 'home' });
  for (const tab of made) {
    const icon = tab.querySelector('svg[viewBox]');
    assert.ok(icon, tab.dataset.tab + ' has no icon');
    assert.ok(icon.querySelector('path, circle'),
      tab.dataset.tab + ' has an empty icon');
    // The word beside it is the accessible name; the drawing must not be
    // announced as a second one.
    assert.equal(icon.getAttribute('aria-hidden'), 'true');
    const label = tab.querySelector('span');
    assert.ok(label, tab.dataset.tab + ' has no label element');
    assert.equal(label.textContent, registry.tabLabel(tab.dataset.tab));
  }
  dom.window.close();
});

/* The phone bar's own rules, read out of the sheet.
 *
 * Returns the rules inside the `max-width: 719px` block that address
 * `nav.site-tabs`, as [selector, declarations] pairs. The nesting is one
 * level deep and the sheet is ours, so a brace counter is honest here; a
 * regex over the whole file is not, because the same selectors appear in
 * the masthead rules above with different values.
 */
function phoneBarRules() {
  const css = read('site_shell.css');
  const rules = [];
  const query = /@media \(max-width: 719px\) \{/g;
  let match;
  while ((match = query.exec(css)) !== null) {
    let depth = 1;
    let index = match.index + match[0].length;
    const start = index;
    while (depth > 0 && index < css.length) {
      if (css[index] === '{') depth += 1;
      else if (css[index] === '}') depth -= 1;
      index += 1;
    }
    const body = css.slice(start, index - 1);
    for (const rule of body.matchAll(/([^{}]+)\{([^{}]*)\}/g)) {
      const selector = rule[1].replace(/\/\*[\s\S]*?\*\//g, '').trim();
      if (/nav\.site-tabs/.test(selector)) rules.push([selector, rule[2]]);
    }
  }
  return rules;
}

const MARKS_CURRENT = /\.active|aria-current|aria-pressed="true"/;

test('the phone bar paints only the current tab amber', () => {
  // THE FAULT THIS CHANGE WAS ABOUT. The bar used to set `color: var(--amber)`
  // on every tab and turn the underline off, so the only difference between
  // the tab you were on and the other four was font-weight 600 at 12px, which
  // a reader cannot see. Measured on all four leagues in both themes.
  const rules = phoneBarRules();
  assert.ok(rules.length >= 4, 'the phone bar has no rules');
  const amber = rules.filter(([, body]) => /color:\s*var\(--amber\)/.test(body));
  assert.ok(amber.length >= 1, 'nothing in the bar is amber');
  for (const [selector] of amber) {
    assert.match(selector, MARKS_CURRENT,
      selector + ' paints a tab amber without it being the current one');
  }
  // And the resting ink is stated, or the site's own `:root a:any-link` rule
  // -- (0,4,1), which outweighs a plain `nav.site-tabs a` -- makes all five
  // amber again. That is HOW the bug happened, so the selector that beats it
  // is pinned, not merely the colour.
  const resting = rules.filter(([selector, body]) =>
    /color:\s*var\(--ink-dim\)/.test(body) && /a:any-link/.test(selector));
  assert.equal(resting.length, 1);
  assert.match(resting[0][0], /:not\(\.active\)/);
  assert.match(resting[0][0], /:not\(\[aria-current="page"\]\)/);
  // THREE NAMES FOR ONE THING. Football's anchors carry `.active` and
  // aria-current, the built heads' links carry aria-current alone, and a tab
  // that is still a button carries aria-pressed. The amber rule has to name
  // all three or a whole league's bar marks nothing -- which is how four
  // leagues came to differ in the first place.
  const marked = amber.map(([selector]) => selector).join(' ');
  for (const form of [/a\.active/, /a\[aria-current="page"\]/,
                      /button\[aria-pressed="true"\]/]) {
    assert.match(marked, form);
  }
});

test('the phone bar is fixed, thumb-sized, and shows its icons', () => {
  const rules = phoneBarRules();
  const find = (test) => rules.find(([selector]) => test.test(selector));
  const bar = find(/^nav\.site-tabs$/);
  assert.ok(bar, 'the bar itself has no rule');
  assert.match(bar[1], /position:\s*fixed/);
  assert.match(bar[1], /bottom:\s*0/);
  const items = find(/nav\.site-tabs a,\s*\n?\s*nav\.site-tabs button/);
  assert.ok(items, 'the tabs have no rule');
  // 44px is the smallest target a thumb hits reliably. These were 36.
  const height = /min-height:\s*(\d+)px/.exec(items[1]);
  assert.ok(height && Number(height[1]) >= 44,
    'a tab is ' + (height ? height[1] : 'no') + 'px tall');
  const icon = find(/nav\.site-tabs svg/);
  assert.ok(icon, 'the icons are never shown');
  assert.match(icon[1], /display:\s*block/);
  // And hidden in the masthead, where the tabs are words at 17px and a
  // drawing beside each would be noise.
  assert.match(read('site_shell.css'),
    /\nnav\.site-tabs svg \{ display: none; \}/);
});

test('the icons here and the ones football draws are the same drawings', () => {
  // TWO COPIES, HELD TOGETHER. Football's masthead is static HTML and loads
  // no script, so ui/dashboard_shell.html carries these paths literally
  // while ui/site_shell.js builds them for the three heads that are built.
  // Nothing else connects the two, and a bar whose icons differ by league is
  // the inconsistency this change was made to end.
  const markup = read('dashboard_shell.html');
  const bar = markup.slice(markup.indexOf('<nav class="tabs site-tabs"'));
  const anchors = bar.slice(0, bar.indexOf('</nav>'));
  const sections = [...anchors.matchAll(/<a data-section="([a-z]+)"[\s\S]*?<\/a>/g)];
  assert.equal(sections.length, 5, 'football does not draw five tabs');
  for (const [block, section] of sections) {
    const drawn = [...block.matchAll(/<path d="([^"]+)"/g)].map(m => m[1]);
    assert.deepEqual(drawn, shell.tabIconPaths(section),
      section + ' is drawn differently in the two heads');
  }
});

/* ---- The team-page section bar ----------------------------------------
 *
 * Football's team page routes: nine tabs, each its own URL. The other three
 * hold a club on ONE scroll -- the NBA's measured 4,034px -- and had no way
 * to reach any of it but the scrollbar. `teamTabs` gives those three the same
 * bar over the sections they already draw.
 */
function tabsDom(body) {
  const dom = new JSDOM('<!doctype html><div id="slot"></div>' + body,
    { url: 'https://example.test/nfl.html#league=nfl&section=teams&team=KC' });
  const scrolled = [];
  dom.window.document.querySelectorAll('h3').forEach(node => {
    node.scrollIntoView = function () { scrolled.push(this.id); };
  });
  return { dom, scrolled, doc: dom.window.document,
           slot: dom.window.document.getElementById('slot') };
}
const SECTIONS = '<h3 id="club-season">Season</h3><h3 id="club-roster">Roster</h3>'
  + '<h3 id="club-season-by-season">Season by season</h3>';

test('the section bar links every section, in page order', () => {
  const { doc, slot } = tabsDom(SECTIONS);
  const nav = shell.teamTabs(slot, [['club-season', 'Season'],
    ['club-roster', 'Roster'], ['club-season-by-season', 'Season by season']]);
  assert.ok(nav, 'a bar');
  assert.equal(nav.className, 'team-tabs');
  const links = [...nav.querySelectorAll('a')];
  assert.deepEqual(links.map(a => a.textContent),
    ['Season', 'Roster', 'Season by season']);
  assert.deepEqual(links.map(a => a.getAttribute('href')),
    ['#club-season', '#club-roster', '#club-season-by-season']);
  // The first section is where the reader is when the page opens, so it is
  // the one marked -- and only it.
  assert.deepEqual(links.map(a => a.getAttribute('aria-current')),
    ['page', null, null]);
  assert.equal(doc.querySelectorAll('nav.team-tabs').length, 1);
});

test('a section the page did not draw is left out of the bar', () => {
  // The sections differ by club: a club with no coaches in the export draws
  // no coaches heading. A link to a heading that is not there would scroll
  // nowhere and mark nothing.
  const { slot } = tabsDom('<h3 id="club-season">Season</h3>'
    + '<h3 id="club-roster">Roster</h3>');
  const nav = shell.teamTabs(slot, [['club-season', 'Season'],
    ['club-coaches', 'Head coaches'], ['club-roster', 'Roster']]);
  assert.deepEqual([...nav.querySelectorAll('a')].map(a => a.textContent),
    ['Season', 'Roster']);
});

test('one section is not a bar, and gets none', () => {
  const { slot, doc } = tabsDom('<h3 id="club-roster">Roster</h3>');
  assert.equal(shell.teamTabs(slot, [['club-roster', 'Roster']]), null);
  assert.equal(doc.querySelectorAll('nav.team-tabs').length, 0);
  // And neither does a club that drew nothing at all.
  assert.equal(shell.teamTabs(slot, []), null);
});

test('pressing a tab moves the reader and leaves the URL alone', () => {
  // All three pages ROUTE ON THE HASH. A bare '#club-roster' written into the
  // address would not name a league or a section, and would throw the reader
  // off the club entirely -- so the press must be prevented and scrolled by
  // hand, not followed.
  const { dom, doc, slot, scrolled } = tabsDom(SECTIONS);
  const before = dom.window.location.hash;
  const nav = shell.teamTabs(slot, [['club-season', 'Season'],
    ['club-roster', 'Roster']], { behavior: 'auto' });
  const roster = nav.querySelectorAll('a')[1];
  const event = new dom.window.MouseEvent('click', { bubbles: true, cancelable: true });
  roster.dispatchEvent(event);
  assert.equal(scrolled.join(), 'club-roster', 'the section is scrolled to');
  assert.ok(event.defaultPrevented, 'the fragment must not be followed');
  assert.equal(dom.window.location.hash, before, 'the club stays in the URL');
  // And the bar now points at where the reader is.
  assert.equal(roster.getAttribute('aria-current'), 'page');
  assert.equal(nav.querySelectorAll('a')[0].getAttribute('aria-current'), null);
  assert.equal(doc.getElementById('club-roster').id, 'club-roster');
});

// A window the test drives: the bar reads innerHeight and scrollY off it and
// listens for its scroll, so a test can put the reader anywhere.
function fakeWindow(innerHeight) {
  const listeners = [];
  return {
    innerHeight: innerHeight, scrollY: 0,
    addEventListener: (name, fn) => { if (name === 'scroll') listeners.push(fn); },
    requestAnimationFrame: fn => fn(),
    scroll: function () { listeners.forEach(fn => fn()); },
    listenerCount: () => listeners.length,
  };
}

test('scrolling moves the mark, in BOTH directions', () => {
  // A reader who scrolls has moved too. A bar that followed clicks alone
  // would point at the top of the page for the whole of the rest of it.
  //
  // AND SCROLLING BACK UP MOVES IT TOO (Codex, P2 on #291). This used to read
  // only the INTERSECTING entries of an IntersectionObserver callback, which
  // cannot answer the question: coming back from a later section into a long
  // earlier one, the later heading merely EXITS and the earlier one is far
  // above the viewport, so nothing intersects and the bar stayed where the
  // reader had been.
  const { dom, slot } = tabsDom(SECTIONS);
  const doc = dom.window.document;
  const view = fakeWindow(900);
  // jsdom lays nothing out, so each heading is told where it is.
  const place = tops => Object.keys(tops).forEach(id => {
    doc.getElementById(id).getBoundingClientRect = () => ({ top: tops[id] });
  });
  // Tall enough that the reader is never at the foot of it; the foot is its
  // own case below.
  Object.defineProperty(doc.documentElement, 'scrollHeight',
    { value: 9000, configurable: true });
  const nav = shell.teamTabs(slot, [['club-season', 'Season'],
    ['club-roster', 'Roster'], ['club-season-by-season', 'Season by season']],
    { window: view });
  assert.equal(view.listenerCount(), 1, 'the bar must listen for a scroll');
  const links = [...nav.querySelectorAll('a')];
  // Down into Roster: its heading is above the reading line, the next one is
  // well below it.
  place({ 'club-season': -1400, 'club-roster': 120, 'club-season-by-season': 2600 });
  view.scrollY = 1500;
  view.scroll();
  assert.deepEqual(links.map(a => a.getAttribute('aria-current')),
    [null, 'page', null]);
  // NOW UP, back into the schedule. Roster's heading has left below the fold
  // and Season's is far above: NOTHING is on screen to intersect.
  place({ 'club-season': -900, 'club-roster': 950, 'club-season-by-season': 3400 });
  view.scrollY = 1000;
  view.scroll();
  assert.deepEqual(links.map(a => a.getAttribute('aria-current')),
    ['page', null, null], 'scrolling back up must move the mark back');
  // At the very top, before any heading has passed the line, the first
  // section is the answer rather than none of them.
  place({ 'club-season': 700, 'club-roster': 2100, 'club-season-by-season': 4000 });
  view.scrollY = 0;
  view.scroll();
  assert.deepEqual(links.map(a => a.getAttribute('aria-current')),
    ['page', null, null]);
});

test('a short section scrolled to the top does not mark the next one', () => {
  // The reading line is near the top of the viewport, not a third of the way
  // down it. At a third, a SHORT section brought to the top puts the NEXT
  // heading above the line as well, and the bar runs one ahead of the reader
  // -- measured on an NFL club page, where Head coach jumped straight to
  // Season by season.
  const { dom, slot } = tabsDom(SECTIONS);
  const doc = dom.window.document;
  const view = fakeWindow(900);
  Object.defineProperty(doc.documentElement, 'scrollHeight',
    { value: 9000, configurable: true });
  const nav = shell.teamTabs(slot, [['club-season', 'Season'],
    ['club-roster', 'Roster'], ['club-season-by-season', 'Season by season']],
    { window: view });
  // Roster's heading is at the top; the section beneath it is only 130px
  // tall, so its heading is at 250 -- under a third of 900, over the line.
  doc.getElementById('club-season').getBoundingClientRect = () => ({ top: -2000 });
  doc.getElementById('club-roster').getBoundingClientRect = () => ({ top: 120 });
  doc.getElementById('club-season-by-season').getBoundingClientRect =
    () => ({ top: 250 });
  view.scrollY = 2100;
  view.scroll();
  assert.deepEqual([...nav.querySelectorAll('a')].map(a => a.getAttribute('aria-current')),
    [null, 'page', null]);
});

test('at the foot of the page the last section is the one being read', () => {
  // Measured on an NCAAM club page: scrolled to its maximum of 1,613, the
  // Roster heading was still 332px down, so the bar said Season while the
  // roster filled the screen. A short last section can never reach the line
  // and the reader can go no further to make it.
  const { dom, slot } = tabsDom(SECTIONS);
  const doc = dom.window.document;
  const view = fakeWindow(900);
  Object.defineProperty(doc.documentElement, 'scrollHeight',
    { value: 2513, configurable: true });
  const nav = shell.teamTabs(slot, [['club-season', 'Season'],
    ['club-roster', 'Roster']], { window: view });
  doc.getElementById('club-season').getBoundingClientRect = () => ({ top: -904 });
  doc.getElementById('club-roster').getBoundingClientRect = () => ({ top: 332 });
  view.scrollY = 1613;                       // 1613 + 900 === scrollHeight
  view.scroll();
  assert.deepEqual([...nav.querySelectorAll('a')].map(a => a.getAttribute('aria-current')),
    [null, 'page']);
  // One pixel short of the foot and the ordinary rule applies again.
  view.scrollY = 1610;
  view.scroll();
  assert.deepEqual([...nav.querySelectorAll('a')].map(a => a.getAttribute('aria-current')),
    ['page', null]);
});

test('the bar reads positions, not an observation band', () => {
  // Codex read the spec as resolving a percentage rootMargin against the
  // root's WIDTH for all four sides, which at 1400x900 would have left the
  // band empty and the bar frozen. Measured in Chromium 1243 it resolves top
  // and bottom against HEIGHT -- `-10% 0px -70% 0px` on a 900px viewport gave
  // rootBounds height 180, not a negative -- so that half of the finding did
  // not hold. The band is gone regardless: an observer fires only when a
  // heading CROSSES an edge, so on a club short enough to show every heading
  // at once it never fired and the bar never moved at all.
  const source = fs.readFileSync(path.join(UI, 'site_shell.js'), 'utf8');
  // Comments say these words -- they explain why the code does not -- so only
  // the code is searched.
  const spy = source.slice(source.indexOf('function teamTabs'))
    .replace(/\/\*[^]*?\*\//g, '').replace(/^\s*\/\/.*$/gm, '');
  assert.doesNotMatch(spy, /rootMargin/);
  assert.doesNotMatch(spy, /IntersectionObserver/,
    'the bar must not depend on an observer firing');
  assert.match(spy, /getBoundingClientRect\(\)\.top <= line/,
    'the current section must be read from every heading\u2019s position');
  assert.match(spy, /addEventListener\('scroll'/);
  assert.match(spy, /passive: true/, 'the listener must not block scrolling');
  assert.match(spy, /requestAnimationFrame/, 'and must be throttled to a frame');
});

test('all three preview pages build the bar from their own headings', () => {
  for (const name of ['nfl.html', 'nba.html', 'basketball.html']) {
    const page = read(name);
    assert.match(page, /function teamSectionTabs\(slot, host\)/,
      name + ' must build its own section list');
    assert.match(page, /window\.SiteShell\.teamTabs\(slot, pairs\)/,
      name + ' must go through the shared builder, not its own');
    assert.match(page, /teamSectionTabs\(tabSlot, host\)/,
      name + ' must call it once the sections exist');
  }
});

/* THE CLUB'S OWN COLOR.
 *
 * ui/team_page.css has always tinted the hero from --team-profile-color and
 * the page from --team-page-color; only football set them, so the other three
 * leagues' clubs all drew the one neutral tint. These pin the half that is
 * easy to get wrong: a club with NO color must not keep the last club's,
 * because the body variable outlives the panel that set it.
 */
const COLORS = { nfl: { ARI: '#531d2f' }, nba: { bkn: 'not a color' } };

function heroIn(dom) {
  const hero = dom.window.document.createElement('div');
  hero.className = 'panel team-hero';
  dom.window.document.body.appendChild(hero);
  return hero;
}

test('a club with a color paints its hero and its page', () => {
  const dom = new JSDOM('<body></body>');
  const hero = heroIn(dom);
  const painted = shell.paintClub(hero, 'nfl', 'ARI', { colors: COLORS });
  assert.equal(painted, '#531d2f');
  assert.equal(hero.style.getPropertyValue('--team-profile-color'), '#531d2f');
  assert.equal(dom.window.document.body.style.getPropertyValue('--team-page-color'),
    '#531d2f', 'the page variable goes on BODY: the sheet declares '
    + '--tm-school on body:has(.team-hero), and a custom property resolves '
    + 'against the element it is declared on');
});

test('a club with no color does not inherit the last club’s', () => {
  const dom = new JSDOM('<body></body>');
  const first = heroIn(dom);
  shell.paintClub(first, 'nfl', 'ARI', { colors: COLORS });
  const second = heroIn(dom);
  assert.equal(shell.paintClub(second, 'nfl', 'LV', { colors: COLORS }), null,
    'the Raiders are silver and black and have no entry');
  assert.equal(second.style.getPropertyValue('--team-profile-color'), '');
  assert.equal(dom.window.document.body.style.getPropertyValue('--team-page-color'),
    '', 'the body variable must be REMOVED, not left on the red club’s');
});

test('a value that is not a hex color is refused', () => {
  const dom = new JSDOM('<body></body>');
  const hero = heroIn(dom);
  assert.equal(shell.paintClub(hero, 'nba', 'bkn', { colors: COLORS }), null);
  assert.equal(hero.style.getPropertyValue('--team-profile-color'), '');
  assert.equal(shell.clubColor('nba', 'nobody', COLORS), null);
  assert.equal(shell.clubColor('wnba', 'ARI', COLORS), null,
    'a league with no table is not an error');
});

test('every preview page loads the color table and paints with its own league', () => {
  const leagues = { 'nfl.html': ['nfl', 'key'], 'nba.html': ['nba', 'key'],
                    'basketball.html': ['ncaambb', 'row.team'] };
  for (const [name, [league, key]] of Object.entries(leagues)) {
    const page = read(name);
    assert.match(page, /<script src="club_brand_colors\.js\?v=[0-9a-f]{12}"><\/script>/,
      name + ' must load the generated table, stamped');
    assert.ok(page.indexOf('club_brand_colors.js') < page.indexOf('site_shell.js'),
      name + ' must load it BEFORE the module that reads it');
    assert.ok(page.includes("window.SiteShell.paintClub(hero, '" + league + "', " + key + ")"),
      name + ' must paint its hero with its own league and club key');
  }
});
