// The season control on a team page's opponent-adjusted scouting panel.
//
// The panel drew one season — the team's latest — because the scouting
// assets existed for 2025 and 2026 alone. The 2026-12-16 backfill gave every
// season from 2008 its play-type splits, so a reader can now ask for one.
//
// The failure worth guarding is quiet: offering a season the exporter
// skipped. The exporter drops a season whose coverage is too thin, and a
// picker built from its own idea of history would offer that year and the
// panel would read "not available" with no hint why.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');

const shell = fs.readFileSync('ui/dashboard_shell.html', 'utf8');

function lift(context, names) {
  const source = names.map(name => {
    const matches = shell.match(new RegExp('^function ' + name + '\\(', 'gm')) || [];
    // Two top-level functions of one name silently replace each other and a
    // test that lifts BY NAME stays green. Shipped twice in this project.
    assert.equal(matches.length, 1, 'the shell must declare ' + name + ' exactly once');
    return shell.match(new RegExp('^function ' + name + '\\([^]*?\\n\\}', 'm'))[0];
  }).join('\n');
  vm.runInNewContext(source + '\nthis.__out = {' + names.join(',') + '};', context);
  return context.__out;
}

const api = (versions, latest) => lift({
  SCOUTING_VERSIONS: versions,
  latestSeasonFor: () => latest,
  esc: v => String(v)
}, ['scoutingSeasons', 'scoutingSeasonPicker', 'scoutingSeasonFor']);

const WIDE = { 2008: 'a', 2009: 'b', 2015: 'c', 2025: 'd', 2026: 'e' };

test('the seasons offered are the ones the exporter actually wrote', () => {
  // Not a range: 2010 to 2014 are absent here exactly as a skipped season
  // would be, and offering them would send a reader to a missing file.
  const { scoutingSeasons } = api(WIDE, 2026);
  // Array.from first: node's deepStrictEqual rejects a vm-context array
  // against an identical host array, because the realms differ.
  assert.deepEqual(Array.from(scoutingSeasons()), [2026, 2025, 2015, 2009, 2008]);
});

test('newest first, because that is the season a reader wants by default', () => {
  const { scoutingSeasons } = api({ 2015: 'c', 2026: 'e', 2009: 'b' }, 2026);
  assert.deepEqual(Array.from(scoutingSeasons()), [2026, 2015, 2009]);
});

test('no control at all when there is no choice to make', () => {
  // One season is what the site had before the backfill. A select holding a
  // single option is furniture that does nothing.
  assert.equal(api({ 2026: 'e' }, 2026).scoutingSeasonPicker(2026), '');
  assert.equal(api({}, 2026).scoutingSeasonPicker(2026), '');
});

test('the control marks the season on screen as selected, and only that one', () => {
  const html = api(WIDE, 2026).scoutingSeasonPicker(2015);
  assert.match(html, /<option value="2015" selected>2015<\/option>/);
  assert.equal((html.match(/selected/g) || []).length, 1);
  assert.match(html, /<option value="2026">2026<\/option>/);
});

test('a season passed as a string still reads as selected', () => {
  // The control hands its own value back as a string on change.
  assert.match(api(WIDE, 2026).scoutingSeasonPicker('2015'),
    /<option value="2015" selected>/);
});

test('a team opens on its own latest covered season, not the newest one', () => {
  // A team that left FBS in 2015 must not open on 2026, where it has no row.
  assert.equal(api(WIDE, 2015).scoutingSeasonFor({ name: 'Idaho' }), 2015);
  assert.equal(api(WIDE, 2026).scoutingSeasonFor({ name: 'Alabama' }), 2026);
});

test('a team whose latest season has no asset falls back to the nearest older one', () => {
  // 2016 was skipped in this fixture; 2015 is the newest the reader can have.
  assert.equal(api(WIDE, 2016).scoutingSeasonFor({ name: 'Idaho' }), 2015);
});

test('a team older than every asset gets the oldest one rather than nothing', () => {
  // 2007 is before the measured floor. Opening on the oldest season that
  // exists is wrong for that team and says so on screen; opening on a file
  // nobody wrote says nothing at all.
  assert.equal(api(WIDE, 2007).scoutingSeasonFor({ name: 'Western Kentucky' }), 2008);
});

test('with no assets at all the panel keeps its old behaviour', () => {
  assert.equal(api({}, 2026).scoutingSeasonFor({ name: 'Alabama' }), 2026);
});
