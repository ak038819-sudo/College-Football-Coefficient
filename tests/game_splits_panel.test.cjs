// The "Rushing and passing" panel on a football game page.
//
// The six values arrive as a POSITIONAL row, so the one defect a reader could
// not detect is a label attached to the wrong position -- which is why the
// page takes the order from the manifest the exporter wrote rather than from a
// list of its own. The other guarded failure is this project's recurring one:
// a missing metric coerced to 0, which here would read as an offence that
// never succeeded rather than one the provider did not measure.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');

const shell = fs.readFileSync('ui/dashboard_shell.html', 'utf8');

function lift(manifest, names) {
  const labels = shell.match(/^const GAME_SPLIT_LABELS = \{[^]*?^\};/m);
  assert.ok(labels, 'the shell must declare GAME_SPLIT_LABELS');
  const source = [labels[0]].concat(names.map(name => {
    const matches = shell.match(new RegExp('^function ' + name + '\\(', 'gm')) || [];
    // Two top-level functions of one name silently replace each other and a
    // test that lifts BY NAME stays green. This project has shipped that twice.
    assert.equal(matches.length, 1, 'the shell must declare ' + name + ' exactly once');
    const m = shell.match(new RegExp('^function ' + name + '\\([^]*?\\n\\}', 'm'));
    return m[0];
  })).join('\n');
  const context = {
    STATIC_MANIFEST: manifest,
    esc: v => String(v).replace(/[&<>"]/g, c =>
      ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c])),
    teamStatLabel: c => String(c),
    boxScoreShard: (id, shards) => ((id % shards) + shards) % shards,
    loadDataScript: () => Promise.resolve()
  };
  vm.runInNewContext(source + '\nthis.__out = {' + names.join(',') + '};', context);
  return context.__out;
}

const FIELDS = ['rush_success_rate', 'rush_ppa', 'rush_explosiveness',
                'pass_success_rate', 'pass_ppa', 'pass_explosiveness'];
const manifest = () => ({
  game_split_fields: FIELDS.slice(),
  game_splits: { 2026: { shards: 32, files: { 0: 'data/game_splits/2026/0.js?v=abc' } } }
});
const api = m => lift(m || manifest(),
  ['gameSplitsEntry', 'gameSplitRows', 'gameSplitsPanel']);

const sides = {
  away: [0.42, 0.12, 1.31, 0.38, -0.04, 1.52],
  home: [0.31, -0.08, 1.04, 0.45, 0.22, 1.18]
};

test('each label sits on the position the manifest gave it', () => {
  const rows = api().gameSplitRows(sides);
  assert.deepEqual(rows.map(r => r.field), FIELDS);
  assert.deepEqual(rows.map(r => r.label),
    ['Rush success', 'Rush PPA', 'Rush explosiveness',
     'Pass success', 'Pass PPA', 'Pass explosiveness']);
  assert.deepEqual(rows.map(r => r.away), sides.away);
  assert.deepEqual(rows.map(r => r.home), sides.home);
});

test('the page follows the exporter when the column order changes', () => {
  // The whole reason the order is not written twice: a page holding its own
  // list would label every number wrongly the day a column moved, and nothing
  // on screen would look broken.
  const m = manifest();
  m.game_split_fields = FIELDS.slice().reverse();
  const rows = api(m).gameSplitRows(sides);
  assert.deepEqual(rows.map(r => r.field), FIELDS.slice().reverse());
  assert.equal(rows[0].label, 'Pass explosiveness');
  assert.equal(rows[0].away, 0.42);        // position 0 of the row, as given
});

test('a column the page has no label for is still shown', () => {
  const m = manifest();
  m.game_split_fields = FIELDS.concat(['rush_stuff_rate']);
  const rows = api(m).gameSplitRows(
    { away: sides.away.concat([0.2]), home: sides.home.concat([null]) });
  assert.equal(rows.length, 7);
  assert.equal(rows[6].label, 'rush_stuff_rate');
  assert.equal(rows[6].away, 0.2);
});

test('a metric neither side reported is not a row of zeros', () => {
  const rows = api().gameSplitRows({
    away: [0.42, 0.12, 1.31, null, null, null],
    home: [0.31, -0.08, 1.04, null, null, null]
  });
  assert.deepEqual(rows.map(r => r.field), FIELDS.slice(0, 3));
});

test('a metric one side reported keeps that side and dashes the other', () => {
  const html = api().gameSplitsPanel(
    { away: [0.42, null, null, null, null, null] }, 'Auburn', 'Alabama');
  assert.match(html, /Rush success/);
  assert.match(html, /42\.0%/);
  assert.match(html, /&mdash;/);                       // the home cell
  assert.doesNotMatch(html, /0\.0%/);                  // never a measured zero
});

test('a real zero is still printed', () => {
  const html = api().gameSplitsPanel(
    { away: [0, 0, 0, 0, 0, 0], home: [0, 0, 0, 0, 0, 0] }, 'Auburn', 'Alabama');
  assert.match(html, /0\.0%/);
  assert.match(html, />0\.00</);
  assert.doesNotMatch(html, /&mdash;/);
});

test('a rate reads as a percentage and PPA to two decimals with a real minus', () => {
  const html = api().gameSplitsPanel(sides, 'Auburn', 'Alabama');
  assert.match(html, /42\.0%/);                        // 0.42 of the away rushes
  assert.match(html, />1\.31</);
  assert.match(html, />−0\.04</);                      // U+2212, not a hyphen
  assert.doesNotMatch(html, />-0\.04</);
});

test('the panel is nothing at all when the game has no splits', () => {
  // Not an empty table: a game page that drew one would read as an offence
  // that never ran or threw.
  assert.equal(api().gameSplitsPanel(null, 'Auburn', 'Alabama'), '');
  assert.equal(api().gameSplitsPanel({}, 'Auburn', 'Alabama'), '');
  assert.equal(api().gameSplitsPanel(
    { away: [null, null, null, null, null, null] }, 'Auburn', 'Alabama'), '');
});

test('team names are escaped into the header', () => {
  const html = api().gameSplitsPanel(sides, 'Texas A&M', '<b>Alabama</b>');
  assert.match(html, /Texas A&amp;M/);
  assert.doesNotMatch(html, /<b>Alabama<\/b>/);
});

test('a season the exporter wrote nothing for asks for no file', () => {
  const m = manifest();
  assert.ok(api(m).gameSplitsEntry(2026));
  assert.equal(api(m).gameSplitsEntry(2015), null);
  // The archive carries no splits at all: the key is absent, not empty.
  assert.equal(api({}).gameSplitsEntry(2026), null);
  // A season in the manifest with no files is not an entry either.
  assert.equal(api({ game_splits: { 2026: {} } }).gameSplitsEntry(2026), null);
});

test('the note says what sample the six averages rest on', () => {
  // A game the provider barely measured reads as "0.0% rush success", which
  // looks like a historic failure rather than three plays.
  const html = api().gameSplitsPanel(
    { away: [0, -0.2, 0, 0, 0, 0], home: [0, -0.43, 0, 0, -0.08, 0] },
    'North Carolina', 'Oklahoma', 3, 3);
  assert.match(html, /Measured on North Carolina’s 3 plays and Oklahoma’s 3 plays\./);
});

test('a missing play count is left out rather than printed as none', () => {
  const html = api().gameSplitsPanel(sides, 'Auburn', 'Alabama', null, 60);
  assert.match(html, /Measured on Alabama’s 60 plays\./);
  assert.doesNotMatch(html, /Auburn’s/);
  // Neither side known: no sentence at all, not "Measured on .".
  assert.doesNotMatch(
    api().gameSplitsPanel(sides, 'Auburn', 'Alabama'), /Measured on/);
});

test('a team name in the sample sentence is escaped', () => {
  const html = api().gameSplitsPanel(sides, 'Texas A&M', 'Alabama', 70, 60);
  assert.match(html, /Texas A&amp;M’s 70 plays/);
});
