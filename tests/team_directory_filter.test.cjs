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
  'directoryMatches', 'renderTeamDirectory', 'fillDirectoryResults',
  'directoryElo', 'directoryRecord', 'directoryRating', 'directoryOrder',
  'sortDirectory', 'rankLookup', 'latestSeasonFor', 'directorySeason', 'eloValue',
  'teamHeaderRecord']) {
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

// The rating helpers are lifted REAL, with the real rankLookup, eloValue and
// record formatter under them, so the ordering is tested against the shape the
// export actually has rather than against a stand-in.
const source = [
  pick(/function isCurrentTeam\([^]*?\n\}/),
  pick(/function currentTeamCount\(\)[^\n]*/),
  pick(/function directoryShowsAll\(\)[^\n]*/),
  pick(/function directoryMatches\([^]*?\n\}/),
  pick(/function renderTeamDirectory\([^]*?\n\}/),
  pick(/const _rankCache = \{\};/),
  pick(/function rankLookup\([^]*?\n\}/),
  pick(/function latestSeasonFor\([^]*?\n\}/),
  pick(/function eloValue\([^]*?\n\}/),
  pick(/function teamHeaderRecord\([^]*?\n\}/),
  pick(/function directorySeason\(\)[^]*?\n\}/),
  pick(/function directoryElo\([^]*?\n\}/),
  pick(/function directoryRecord\([^]*?\n\}/),
  pick(/function directoryRating\([^]*?\n\}/),
  pick(/function directoryOrder\(\)[^]*?\n\}/),
  pick(/function sortDirectory\([^]*?\n\}\n/),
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
    // The rating side reads DATA directly. Alabama is rated and Ohio State is
    // not, so every case can tell "unrated" from "last".
    DATA: over.DATA || {
      years_all: [1981, 2025, 2026],
      // 1981 rates Princeton and Ohio State, and the 2026 board rates
      // neither. Any helper that walks back to a team's own last rated season
      // prints these figures, so every "no rating" assertion below would go
      // vacuous without them.
      team_elo_by_year: {
        2026: [
          { team: 'Princeton Tigers Rival', elo: 1801.2 },
          { team: 'Alabama', elo: 1702.4 }
        ],
        1981: [
          { team: 'Ohio State', elo: 1623.5 },
          { team: 'Princeton', elo: 1495.0 }
        ]
      },
      team_records_by_year: { 2026: { 1: [9, 3, 0], 3: [11, 1, 0] },
                              1981: { 2: [8, 3, 0], 10: [6, 3, 0] } },
      non_fbs_records_by_year: {}
    },
    state: { section: 'teams', subview: '', query: '', allTeams: false, year: 2026,
             teamOrder: 'name', ...over },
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
    ' renderTeamDirectory, fillDirectoryResults, directoryRating, directoryOrder,' +
    ' sortDirectory, directoryElo, directorySeason };', context);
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

/* ---- the rating on the card -------------------------------------------
 *
 * This page listed 138 programs as a logo, a conference, a year and a stadium
 * link, and not one number -- an alphabetical phone book on a site whose
 * subject is a rating. The other three leagues' directories all carried one.
 */
test('a rated team\'s card leads with its Elo, rank and record', () => {
  const { fillDirectoryResults, results } = load(CURRENT);
  fillDirectoryResults(CURRENT, '');
  const card = results.innerHTML;
  assert.match(card, /class="rating-val">1702</,
    'Alabama\'s rating is drawn with the shared anchor class');
  assert.match(card, /#2 of 2 · 9–3/, 'the rank and record are its caption');
  // The rating is INSIDE the card's link, above the conference line, not
  // appended after the stadium block.
  const alabama = card.slice(card.indexOf('Alabama'));
  assert.ok(alabama.indexOf('rating-val') < alabama.indexOf('<small>'),
    'the rating sits above the conference line');
});

test('a program the season does not rate gets no tile at all', () => {
  // Half the directory's rows are programs that left the top division. A dash
  // or a 1500 would read as a measurement; nothing is the honest answer.
  const { directoryRating } = load([...CURRENT, ...GONE]);
  assert.equal(directoryRating(GONE[0]), '');
  assert.equal(directoryRating(CURRENT[1]), '',
    'Ohio State is in the directory but not on the 2026 board');
  assert.match(directoryRating(CURRENT[0]), /rating-val/);
});

/* ---- ONE season, never the team's own last one ------------------------- */

test('the directory reads the latest season, not each team\'s last rated one', () => {
  const { directorySeason } = load([...CURRENT, ...GONE]);
  assert.equal(directorySeason(), 2026);
});

test('a program off the current board stays unrated though an older season rated it', () => {
  // The shipped payload has an older Elo for ALL 151 programs that left major
  // college football -- Alameda Coast Guard's is from 1944. Walking back to a
  // team's own last rated season prints that figure and that season's rank
  // beside a 2026 one.
  const { directoryRating, directoryElo } = load([...CURRENT, ...GONE]);
  assert.equal(directoryElo(GONE[0]), null, 'Princeton is 1981 only');
  assert.equal(directoryRating(GONE[0]), '',
    'a 1981 rating must not surface on the 2026 directory');
  assert.equal(directoryRating(CURRENT[1]), '',
    'Ohio State is 1981 only too, and is current, so the filter cannot save us');
});

test('the record comes from the directory season as well', () => {
  // Ohio State has a 1981 record in the fixture and no 2026 one. A rating
  // pinned to 2026 with a record from 1981 would be two seasons in one line.
  const { directoryRating } = load([...CURRENT, ...GONE]);
  assert.doesNotMatch(directoryRating(CURRENT[1]), /8–3/);
  assert.match(directoryRating(CURRENT[0]), /9–3/, 'Alabama 2026');
});

test('the by-rating order never mixes seasons', () => {
  const { sortDirectory } = load([...CURRENT, ...GONE], { teamOrder: 'rating' });
  const all = sortDirectory([...CURRENT, ...GONE]);
  // Only the two the 2026 board rates lead; 1981's 1623.5 must not land
  // between 1801.2 and 1702.4, and 1981's 1495.0 must not lead the GONE rows.
  assert.deepEqual(names(all).slice(0, 2), ['Princeton Tigers Rival', 'Alabama']);
  assert.deepEqual(names(all).slice(2),
    ['Carlisle', 'Ohio State', 'Pacific', 'Princeton'],
    'every unrated row follows, in name order');
});

test('the order is A–Z until it is asked to be by rating', () => {
  const az = load([...CURRENT, ...GONE]);
  assert.equal(az.directoryOrder(), 'name');
  // A-Z leaves the list exactly as it came, which is the order TEAMS is in.
  assert.deepEqual(names(az.sortDirectory(CURRENT)), names(CURRENT));

  const byRating = load([...CURRENT, ...GONE], { teamOrder: 'rating' });
  assert.equal(byRating.directoryOrder(), 'rating');
  assert.deepEqual(names(byRating.sortDirectory(CURRENT)),
    ['Princeton Tigers Rival', 'Alabama', 'Ohio State'],
    '1801, then 1702, then the unrated one');
});

test('an unrated program sorts after every rated one, never as the worst', () => {
  const { sortDirectory } = load([...CURRENT, ...GONE], { teamOrder: 'rating' });
  // THE PAIR THAT DECIDES IT: Carlisle is unrated and its name sorts BEFORE
  // the rated team's, so a comparator that forgets the unrated and falls
  // through to the name puts Carlisle first. On the longer list the sort can
  // land right by accident; on two elements it cannot.
  assert.deepEqual(names(sortDirectory([GONE[1], CURRENT[2]])),
    ['Princeton Tigers Rival', 'Carlisle']);
  assert.deepEqual(names(sortDirectory([CURRENT[2], GONE[1]])),
    ['Princeton Tigers Rival', 'Carlisle'], 'and the same from the other side');

  const ordered = names(sortDirectory([...GONE, ...CURRENT]));
  assert.deepEqual(ordered.slice(0, 2), ['Princeton Tigers Rival', 'Alabama']);
  // The four unrated ones follow, alphabetically among themselves rather than
  // in whatever order they arrived.
  assert.deepEqual(ordered.slice(2),
    ['Carlisle', 'Ohio State', 'Pacific', 'Princeton']);
});

test('the order control says which order is on, and the other is a button', () => {
  const az = load(CURRENT).renderTeamDirectory();
  assert.match(az, /data-order="name" aria-pressed="true"/);
  assert.match(az, /data-order="rating" aria-pressed="false"/);
  const rated = load(CURRENT, { teamOrder: 'rating' }).renderTeamDirectory();
  assert.match(rated, /data-order="name" aria-pressed="false"/);
  assert.match(rated, /data-order="rating" aria-pressed="true"/);
});

test('the rendered list is in the chosen order, not only the helper', () => {
  const { fillDirectoryResults, results } = load(CURRENT, { teamOrder: 'rating' });
  fillDirectoryResults(CURRENT, '');
  const order = ['Princeton Tigers Rival', 'Alabama', 'Ohio State']
    .map(name => results.innerHTML.indexOf('>' + name + '<'));
  assert.ok(order.every(i => i >= 0), 'every team is listed');
  assert.deepEqual(order, [...order].sort((a, b) => a - b),
    'the cards are drawn in rating order');
});
