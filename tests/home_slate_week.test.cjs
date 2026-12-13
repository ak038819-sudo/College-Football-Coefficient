/* Which week the Home slate opens on.
 *
 * CFBD numbers postseason games from week 1, so a bowl's `week` looks like the
 * first week of the regular season. On 2026-12-13 the first bowl became the
 * next scheduled game in the live feed and Home opened on Week 1 of the
 * season -- in December, with the whole year behind it. The dashboard_ui
 * journey cannot pin this on its own: today the right answer IS 'post', so
 * "always postseason" passes there too. Both branches are pinned here.
 */
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');

const shell = fs.readFileSync('ui/dashboard_shell.html', 'utf8');

const declarations = shell.match(/function slateWeekOf\(/g) || [];
test('slateWeekOf is declared exactly once in the shell', () => {
  // Two top-level functions of one name silently replace each other here, and
  // a test that lifts BY NAME never notices which one it got.
  assert.equal(declarations.length, 1);
});

const source = shell.match(/function slateWeekOf\([^]*?\n\}/)[0];
const context = {};
vm.runInNewContext(source + '\nthis.slateWeekOf = slateWeekOf;', context);
const { slateWeekOf } = context;

test('a postseason game belongs to the postseason, whatever week it claims', () => {
  // This is the real row shape: a bowl with phase set and week 1.
  assert.equal(slateWeekOf({ phase: 1, week: 1 }), 'post');
  assert.equal(slateWeekOf({ phase: 1, week: 15 }), 'post');
});

test('a regular-season game keeps its own week', () => {
  assert.equal(slateWeekOf({ phase: 0, week: 7 }), 7);
  assert.equal(slateWeekOf({ week: 12 }), 12);
  assert.equal(slateWeekOf({ phase: null, week: 1 }), 1);
});

test('no row at all is no week, so the caller can fall back', () => {
  // Not 'post' and not 0: the caller distinguishes "nothing to go on" from a
  // real answer with `||`, and either of those would end that chain early.
  assert.equal(slateWeekOf(null), null);
  assert.equal(slateWeekOf(undefined), null);
});

test('the shell asks slateWeekOf rather than reading week itself', () => {
  const body = shell.match(/function hydrateHomeDiscovery\([^]*?\n\}\n/)[0];
  assert.match(body, /slateWeekOf\(data\.byId\.get/,
    'the default week is chosen without going through slateWeekOf');
  assert.doesNotMatch(body, /data\.byId\.get\(Number\(first\?\.id\)\)\?\.week/,
    'the bowl week number is being read at face value again');
});
