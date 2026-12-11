/* ONE TABLE STYLE FOR FOUR LEAGUES.
 *
 * Austin's audit, item 3. The site had two table styles: the three
 * hand-written pages drew a dense board (a hairline under each row, 6px/8px
 * of padding, a small uppercase header), and ui/dashboard.html drew a
 * bordered grid with a line on all four sides of every cell, 10px/12px of
 * padding and zebra striping -- about 40% more height a row, reading as a
 * spreadsheet rather than as a board.
 *
 * ui/site_tables.css is the dense one, for all four. These tests are the same
 * three this file's sibling makes for ui/site_shell.css, because a shared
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

test('every league page links the shared table style', () => {
  for (const page of BUILT) {
    assert.match(read(page),
      /<link rel="stylesheet" href="site_tables\.css\?v=[0-9a-f]{12}">/,
      `${page} links ui/site_tables.css, stamped`);
  }
});

test('the shared sheet is the dense board, not the bordered grid', () => {
  const sheet = read('site_tables.css');
  // The row rule: a hairline UNDER a row and nothing down its sides. A ranked
  // table is read down a column, so vertical rules separate things nobody
  // compares across.
  assert.match(sheet, /th, td \{[^}]*border-bottom: 1px solid var\(--line\)/);
  assert.doesNotMatch(sheet, /th, td \{[^}]*border: 1px solid/);
  // Full width. dashboard.html's tables were `width: auto`, which shrank an
  // eight-column board to about 55% of a 1400px panel.
  assert.match(sheet, /^table \{[^}]*width: 100%/ms);
  // No zebra: the hairlines already separate the rows, and striping on top
  // of them is two answers to one question.
  assert.doesNotMatch(sheet, /nth-child\(even\)/);
  // Every colour is a token. All four pages carry the same ones in light and
  // dark, and a literal here would be right in one theme only.
  // `none` and `inherit` name no colour at all, so they cannot be wrong in
  // one theme; everything that DOES name one has to come from a token.
  const colours = sheet.match(/(?:color|background)\s*:\s*([^;]+);/g) || [];
  for (const line of colours) {
    assert.match(line, /var\(--|color-mix\(|transparent|none|inherit/,
      `${line.trim()} must come from a token`);
  }
  assert.ok(colours.length > 3, 'the sheet does set colours');
});

test('no page keeps a private copy of the table base', () => {
  // A second copy does not show up as a conflict: it simply wins or loses on
  // cascade order, and the page it is on drifts from the other three.
  for (const page of SOURCES) {
    const html = read(page);
    const css = html.slice(html.indexOf('<style>'), html.lastIndexOf('</style>'));
    assert.doesNotMatch(css, /^\s*table \{/m,
      `${page} must leave the table base to ui/site_tables.css`);
    assert.doesNotMatch(css, /^\s*th, td \{/m,
      `${page} must leave the cell rule to ui/site_tables.css`);
    assert.doesNotMatch(css, /^\s*td\.num, th\.num \{/m,
      `${page} must leave the number cell to ui/site_tables.css`);
  }
});

test('every page that draws a board can reorder it', () => {
  // ui/stats.js is the comparator, and it is the ONE comparator: '#12' is
  // twelve, '+8.14' is a signed number, an em dash is no value. A page that
  // draws a ranked board and does not load it leaves the reader unable to
  // ask the obvious question of it.
  for (const page of ['nfl.html', 'nba.html', 'basketball.html']) {
    const html = read(page);
    assert.match(html, /<script src="stats\.js\?v=[0-9a-f]{12}"><\/script>/,
      `${page} loads the comparator`);
    assert.match(html, /function sortable\(table\) \{/, `${page} has the helper`);
    assert.match(html, /CfbStats\.enhanceTable/,
      `${page} goes through the shared comparator, not one of its own`);
  }
  // The guard is the point: the module is a separate request, and a board
  // that cannot be reordered is better than a board that does not draw.
  for (const page of ['nfl.html', 'basketball.html']) {
    assert.match(read(page),
      /if \(window\.CfbStats && typeof window\.CfbStats\.enhanceTable === 'function'\)/,
      `${page} guards on the module being there`);
  }
});

test('the NFL and basketball boards are handed to the comparator', () => {
  // The bug this would catch: `#board` is the <tbody>, and enhanceTable wants
  // the table that owns the header row it turns into buttons. Passing the
  // tbody finds no headers and silently does nothing.
  for (const page of ['nfl.html', 'basketball.html']) {
    const html = read(page);
    assert.match(html, /if \(body\.parentNode\) sortable\(body\.parentNode\);/,
      `${page} sorts the table, not its body`);
  }
});
