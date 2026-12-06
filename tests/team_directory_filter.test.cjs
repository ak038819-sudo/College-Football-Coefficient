/* The Teams directory's current/all filter, lifted out of the production shell.
 *
 * The directory lists 289 programs since the 1869-1979 archive was promoted.
 * Only 138 of them play in the latest season, so the default is the current
 * field and `all=1` opens the rest. The route side is tests/navigation.test.cjs.
 */
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');

const shell = fs.readFileSync('ui/dashboard_shell.html', 'utf8');

for (const name of ['isCurrentTeam', 'currentTeamCount', 'directoryShowsAll',
  'directoryMatches', 'renderTeamDirectory', 'fillDirectoryResults']) {
  // Two declarations of one name silently replace each other here, and a test
  // that lifts BY NAME never notices which one it got.
  const found = shell.match(new RegExp('function ' + name + '\\(', 'g')) || [];
  assert.equal(found.length, 1, name + ' must be declared exactly once in the shell');
}

const pick = re => {
  const m = shell.match(re);
  assert.ok(m, 'source block not found: ' + re);
  return m[0];
};

const source = [
  pick(/function isCurrentTeam\([^]*?\n\}/),
  pick(/function currentTeamCount\(\)[^\n]*/),
  pick(/function directoryShowsAll\(\)[^\n]*/),
  pick(/function directoryMatches\([^]*?\n\}/),
  pick(/function renderTeamDirectory\([^]*?\n\}/),
  pick(/function fillDirectoryResults\([^]*?\n\}\n/)
].join('\n');

const esc = v => String(v).replaceAll('&', '&amp;').replaceAll('<', '&lt;')
  .replaceAll('>', '&gt;').replaceAll('"', '&quot;');
const normalizeSearch = value => String(value || '').normalize('NFKD')
  .replace(/[̀-ͯ]/g, '').toLowerCase().replace(/[^a-z0-9]/g, '');

const CURRENT = [
  { id: 1, name: 'Alabama', slug: 'alabama', conference: 'SEC', conference_year: 2026 },
  { id: 2, name: 'Ohio State', slug: 'ohio-state', conference: 'Big Ten', conference_year: 2026 },
  { id: 3, name: 'Princeton Tigers Rival', slug: 'rival', conference: 'SEC', conference_year: 2026 }
];
const GONE = [
  { id: 10, name: 'Princeton', slug: 'princeton', conference: null, conference_year: null },
  { id: 11, name: 'Carlisle', slug: 'carlisle', conference: null, conference_year: 1917 },
  { id: 12, name: 'Pacific', slug: 'pacific', conference: 'Big West', conference_year: 1995 }
];

// A fresh context per case: TEAMS, LATEST_SEASON and state are module-level in
// the shell, and the functions read them directly.
function load(teams, over = {}) {
  const results = { innerHTML: '' };
  const context = {
    esc, TEAMS: teams, LATEST_SEASON: 2026,
    CfbNavigation: { normalizeSearch },
    state: { section: 'teams', subview: '', query: '', allTeams: false, year: 2026, ...over },
    stadiumData: null,
    teamHomeStadiums: () => [],
    stadiumLinks: () => '',
    teamHref: name => '#team=' + name,
    logoMarkup: () => '',
    teamsSwitch: () => '<nav></nav>',
    renderConferenceDirectory: () => '<div id="confs"></div>',
    document: { getElementById: id => (id === 'directory-results' ? results : null) }
  };
  vm.runInNewContext(source +
    '\nthis.api = { isCurrentTeam, currentTeamCount, directoryShowsAll, directoryMatches,' +
    ' renderTeamDirectory, fillDirectoryResults };', context);
  return { ...context.api, results, state: context.state };
}

const text = html => html.replace(/<[^>]*>/g, ' ').replace(/\s+/g, ' ').trim();
const names = rows => rows.map(t => t.name);

/* ---- what "current" means --------------------------------------------- */

test('a program is current when its membership reaches the latest season', () => {
  const { isCurrentTeam } = load([...CURRENT, ...GONE]);
  assert.equal(isCurrentTeam(CURRENT[0]), true);
  assert.equal(isCurrentTeam(GONE[2]), false, 'Pacific last had a conference in 1995');
});

test('a program with no membership row at all is not current', () => {
  // `Number(null)` is 0, and `0 === 2026` is false -- but a truthiness check
  // here would have been just as wrong in the other direction, so pin it.
  const { isCurrentTeam } = load([...CURRENT, ...GONE]);
  assert.equal(isCurrentTeam(GONE[0]), false);
  assert.equal(isCurrentTeam({}), false);
  assert.equal(isCurrentTeam(null), false);
});

test('nothing is current when the archive has no latest season', () => {
  const results = { innerHTML: '' };
  const context = {
    esc, TEAMS: CURRENT, LATEST_SEASON: null, CfbNavigation: { normalizeSearch },
    state: { query: '', allTeams: false },
    document: { getElementById: () => results }
  };
  vm.runInNewContext(source + '\nthis.api = { isCurrentTeam, directoryShowsAll };', context);
  assert.equal(context.api.isCurrentTeam(CURRENT[0]), false);
});

/* ---- the default view ------------------------------------------------- */

test('the directory shows only the current field by default', () => {
  const { directoryMatches } = load([...CURRENT, ...GONE]);
  const { teams, hidden } = directoryMatches([], '', false);
  assert.deepEqual(names(teams), ['Alabama', 'Ohio State', 'Princeton Tigers Rival']);
  assert.equal(hidden, 3, 'the three departed programs are counted, not dropped silently');
});

test('the checkbox opens the directory to every program', () => {
  const { directoryMatches } = load([...CURRENT, ...GONE]);
  const { teams, hidden } = directoryMatches([], '', true);
  assert.equal(teams.length, 6);
  assert.equal(hidden, 0);
  assert.ok(names(teams).includes('Carlisle'));
});

test('an empty current field falls back to showing every program', () => {
  // A membership refresh that lands without the new season must not leave the
  // tab blank; the checkbox is disabled rather than lying about the default.
  const { directoryShowsAll, currentTeamCount, renderTeamDirectory } = load(GONE);
  assert.equal(currentTeamCount(), 0);
  assert.equal(directoryShowsAll(), true);
  assert.match(renderTeamDirectory(), /id="team-show-all"[^>]*disabled/);
});

test('the checkbox is unticked by default and ticked when all teams are shown', () => {
  const off = load([...CURRENT, ...GONE]).renderTeamDirectory();
  assert.match(off, /id="team-show-all"/);
  assert.doesNotMatch(off, /id="team-show-all"[^>]*checked/);
  const on = load([...CURRENT, ...GONE], { allTeams: true }).renderTeamDirectory();
  assert.match(on, /id="team-show-all"[^>]*checked/);
});

/* ---- searching across the boundary ------------------------------------ */

test('a search that only matches a departed program says so instead of nothing', () => {
  const page = load([...CURRENT, ...GONE], { query: 'carlisle' });
  page.fillDirectoryResults([]);
  const out = page.results.innerHTML;
  assert.match(out, /id="directory-show-all"/, 'the reader is offered the hidden match');
  assert.match(text(out), /show the 1 match from earlier seasons/);
  assert.doesNotMatch(out, /No matching teams/,
    'the archive holds Carlisle, so the page must not deny it');
  assert.equal((out.match(/id="directory-show-all"/g) || []).length, 1,
    'one offer, not one in the count line and another in the empty note');
});

test('a search matching both sides lists the current one and counts the rest', () => {
  const page = load([...CURRENT, ...GONE], { query: 'princeton' });
  page.fillDirectoryResults([]);
  const out = text(page.results.innerHTML);

  assert.match(out, /^1 team in 2026 matching .princeton.\. show the 1 match from earlier seasons/);
});

test('with the checkbox on, nothing is held back and no offer is made', () => {
  const page = load([...CURRENT, ...GONE], { query: 'princeton', allTeams: true });
  page.fillDirectoryResults([]);
  const out = page.results.innerHTML;
  assert.doesNotMatch(out, /directory-show-all/);
  assert.match(text(out), /^2 teams matching/);
});

test('the count line names the season only while the view is filtered', () => {
  const filtered = load([...CURRENT, ...GONE]);
  filtered.fillDirectoryResults([]);
  assert.match(text(filtered.results.innerHTML), /^3 teams in 2026\. [A-Z]/);
  const all = load([...CURRENT, ...GONE], { allTeams: true });
  all.fillDirectoryResults([]);
  assert.match(text(all.results.innerHTML), /^6 teams\./);
});

test('the unsearched list offers no second control beside the checkbox', () => {
  // Austin's rule: nothing on screen repeats a control already on screen. With
  // no search the checkbox sits directly above this line, so the count stands
  // alone and the inline offer belongs to searching only.
  const page = load([...CURRENT, ...GONE]);
  page.fillDirectoryResults([]);
  assert.doesNotMatch(page.results.innerHTML, /directory-show-all/);
});

test('an alias still finds a current team through the filter', () => {
  const page = load([...CURRENT, ...GONE], { query: 'bama' });
  page.fillDirectoryResults([{ id: 1, aliases: ['Bama', 'Crimson Tide'] }]);
  assert.match(text(page.results.innerHTML), /^1 team in 2026 matching .bama.\./);
});

test('a real search miss is still reported as a miss', () => {
  const page = load([...CURRENT, ...GONE], { query: 'zzzznotateam', allTeams: true });
  page.fillDirectoryResults([]);
  assert.match(page.results.innerHTML, /No matching teams/);
});

/* ---- the published payload agrees with the rule ----------------------- */

test('the shipped payload has a current field, and it is the rated field', () => {
  // A measurement on the real data: "current" must not be an empty set or the
  // whole directory, and it must be the teams the latest Elo board rates.
  const data = JSON.parse(fs.readFileSync('ui/dashboard_data.json', 'utf8'));
  const latest = Math.max(...data.years_all);
  const current = data.teams.filter(t => Number(t.conference_year) === latest);
  assert.ok(current.length > 100, 'current field is ' + current.length);
  assert.ok(current.length < data.teams.length,
    'the filter must actually hide something or it is not worth a checkbox');
  const rated = new Set((data.team_elo_by_year[String(latest)] || []).map(r => r.team));
  assert.ok(rated.size > 0, 'the latest season must have a rated board to compare against');
  assert.deepEqual(current.map(t => t.name).sort(),
    [...rated].sort(), 'the current field and the rated field must be the same teams');
});
